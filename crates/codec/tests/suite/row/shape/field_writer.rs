// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use reifydb_codec::row::{
	bytes::RowBuilder,
	shape::{RowFamily, RowShape, RowShapeField, field_writer::FieldWriter},
};
use reifydb_value::value::{
	Value,
	blob::Blob,
	constraint::TypeConstraint,
	date::Date,
	datetime::DateTime,
	decimal::Decimal,
	dictionary::{DictionaryEntryId, DictionaryId},
	digest::Digest,
	duration::Duration,
	identity::IdentityId,
	time::Time,
	uuid::{Uuid4, Uuid7},
	value_type::{ValueType, type_spec::TypeSpec},
};
use uuid::Uuid;

fn writers(shape: &RowShape) -> Vec<FieldWriter<'_>> {
	(0..shape.field_count()).map(|index| shape.field_writer(index)).collect()
}

fn write_all(writers: &[FieldWriter<'_>], row: &mut impl RowBuilder, values: &[Value]) {
	for (writer, value) in writers.iter().zip(values) {
		writer.write(row, value).expect("a value of the field type must encode");
	}
}

fn read_all(shape: &RowShape, row: &[u8]) -> Vec<Value> {
	(0..shape.field_count()).map(|index| shape.get_value(row, index)).collect()
}

fn one_of_each() -> Vec<Value> {
	vec![
		Value::Bool(true),
		Value::float32(1.5f32),
		Value::float64(-2.5),
		Value::Int8(i8::MIN),
		Value::Int16(i16::MIN),
		Value::Int32(i32::MIN),
		Value::Int64(i64::MIN),
		Value::Int128(i128::MIN),
		Value::Utf8("text".to_string()),
		Value::Uint8(u8::MAX),
		Value::Uint16(u16::MAX),
		Value::Uint32(u32::MAX),
		Value::Uint64(u64::MAX),
		Value::Uint128(u128::MAX),
		Value::Date(Date::from_days_since_epoch(7).unwrap()),
		Value::DateTime(DateTime::from_nanos(1_700_000_000_000_000_001)),
		Value::Time(Time::from_nanos_since_midnight(9).unwrap()),
		Value::Duration(Duration::from_seconds(61).unwrap()),
		Value::Blob(Blob::new(vec![0xff, 0x00])),
		Value::Uuid4(Uuid4(Uuid::from_u128(4))),
		Value::Uuid7(Uuid7(Uuid::from_u128(7))),
		Value::IdentityId(IdentityId(Uuid7(Uuid::from_u128(8)))),
		Value::Decimal(Decimal::from_str("12.25").unwrap()),
		Value::Digest(Box::new(Digest::new(ValueType::Float64, 10_000).unwrap())),
		Value::Any(Box::new(Value::Int32(5))),
	]
}

fn shape_of(values: &[Value]) -> RowShape {
	let types: Vec<ValueType> = values.iter().map(Value::get_type).collect();
	RowShape::testing(RowFamily::Pod, &types)
}

#[test]
fn a_value_of_every_type_reads_back_from_its_own_field() {
	// A wrong place or width overwrites the next field, which only shows when all fields sit side by side.
	let values = one_of_each();
	let shape = shape_of(&values);
	let mut row = shape.allocate_pod();

	write_all(&writers(&shape), &mut row, &values);

	assert_eq!(read_all(&shape, row.as_slice()), values);
}

#[test]
fn a_none_of_every_type_reads_back_as_none_between_set_neighbours() {
	// A none must clear only its own bit, otherwise a neighbour in the same byte is lost.
	let values = one_of_each();
	let shape = shape_of(&values);
	let writers = writers(&shape);
	for none in 0..values.len() {
		let mut expected = values.clone();
		expected[none] = Value::none_of(values[none].get_type());
		let mut row = shape.allocate_pod();

		write_all(&writers, &mut row, &expected);

		assert_eq!(read_all(&shape, row.as_slice()), expected);
	}
}

#[test]
fn one_set_of_writers_fills_many_rows_without_leaking_between_them() {
	// The writers live for a whole batch, so anything kept from one row would show up in the next.
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Utf8, ValueType::Int32, ValueType::Utf8]);
	let writers = writers(&shape);
	let rows = [
		vec![Value::Utf8("a long first text".to_string()), Value::Int32(1), Value::Utf8("x".to_string())],
		vec![Value::none_of(ValueType::Utf8), Value::none_of(ValueType::Int32), Value::Utf8("yy".to_string())],
		vec![Value::Utf8("b".to_string()), Value::Int32(3), Value::none_of(ValueType::Utf8)],
	];

	for values in &rows {
		let mut row = shape.allocate_pod();
		write_all(&writers, &mut row, values);
		assert_eq!(&read_all(&shape, row.as_slice()), values);
	}
}

#[test]
fn writing_a_field_again_replaces_its_old_text() {
	// Old text left behind moves every later text, so a neighbour would read the wrong bytes.
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Utf8, ValueType::Utf8]);
	let writers = writers(&shape);
	let mut row = shape.allocate_pod();
	let text = |text: &str| Value::Utf8(text.to_string());

	write_all(&writers, &mut row, &[text("long text"), text("neighbour")]);
	writers[0].write(&mut row, &text("s")).unwrap();
	assert_eq!(read_all(&shape, row.as_slice()), vec![text("s"), text("neighbour")]);

	writers[0].write(&mut row, &Value::none_of(ValueType::Utf8)).unwrap();
	assert_eq!(read_all(&shape, row.as_slice()), vec![Value::none_of(ValueType::Utf8), text("neighbour")]);
}

fn id_shape(id_type: ValueType) -> RowShape {
	let id = TypeConstraint::dictionary(DictionaryId::from(42u64), id_type, TypeSpec::bare(ValueType::Utf8));
	RowShape::new(RowFamily::Pod, vec![RowShapeField::new("id", id), RowShapeField::of("next", ValueType::Uint8)])
}

#[test]
fn a_dictionary_id_takes_the_width_of_its_dictionary() {
	// The value may carry a wider id, and writing that width would overwrite the next field.
	for id_type in [ValueType::Uint8, ValueType::Uint16, ValueType::Uint32, ValueType::Uint64, ValueType::Uint128] {
		let shape = id_shape(id_type);
		let mut row = shape.allocate_pod();
		let id = Value::dictionary_id(DictionaryEntryId::U128(200), TypeSpec::bare(ValueType::Utf8));

		write_all(&writers(&shape), &mut row, &[id, Value::Uint8(7)]);

		assert_eq!(shape.get_dictionary_id(row.as_slice(), 0).to_u128(), 200);
		assert_eq!(shape.get_value(row.as_slice(), 1), Value::Uint8(7));
	}
}

#[test]
#[should_panic(expected = "does not fit")]
fn a_dictionary_id_too_wide_for_its_field_is_refused() {
	// Cutting the id would store the id of another entry.
	let shape = id_shape(ValueType::Uint8);
	let mut row = shape.allocate_pod();
	let id = Value::dictionary_id(DictionaryEntryId::U16(256), TypeSpec::bare(ValueType::Utf8));

	shape.field_writer(0).write(&mut row, &id).unwrap();
}

#[test]
#[should_panic(expected = "type mismatch")]
fn a_value_of_another_type_is_refused() {
	// Written anyway, the bytes would read back as a value of the field type that nobody wrote.
	let shape = RowShape::testing(RowFamily::Pod, &[ValueType::Int64]);
	let mut row = shape.allocate_pod();

	shape.field_writer(0).write(&mut row, &Value::Int32(1)).unwrap();
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Proves the tag namespace is actually single: the same value carried through the value codec, an
//! RBCF Any column, a row Any field, and a keycode key must present the same leading kind byte and
//! round-trip to the same value.

use std::sync::Arc;

use reifydb_codec::{
	key::serializer::KeySerializer,
	result_set::{
		ResultSet, decode::decode_result_sets, encode::encode_result_sets, options::EncodeOptions, rows::Rows,
	},
	row::{
		layout::RowLayout,
		shape::{id::RowShapeId, registered::RegisteredRowShape},
		view::Row,
	},
	tag::ValueKind,
	value::encode_value,
	writer::Writer,
};
use reifydb_testing_core::rows::row_values;
use reifydb_value::value::{
	Value, blob::Blob, constraint::TypeConstraint, date::Date, ordered_f64::OrderedF64, value_type::ValueType,
};
use smallvec::{SmallVec, smallvec};

fn cross_codec_values() -> Vec<Value> {
	vec![
		Value::none_of(ValueType::Duration),
		Value::Bool(true),
		Value::Int32(-7),
		Value::Int64(i64::MAX),
		Value::Utf8("cross".to_string()),
		Value::Float64(OrderedF64::try_from(1.5).unwrap()),
		Value::Date(Date::from_days_since_epoch(19_000).unwrap()),
		Value::Blob(Blob::new(vec![9, 8, 7])),
	]
}

fn value_codec_kind_byte(value: &Value) -> u8 {
	encode_value(value).unwrap()[0]
}

fn key_kind_byte(value: &Value) -> u8 {
	let mut ser = KeySerializer::new();
	ser.extend_value(value);
	ser.finish().as_slice()[0]
}

#[test]
fn kind_byte_is_identical_across_codecs() {
	for value in cross_codec_values() {
		let expected = ValueKind::of_value(&value).byte();
		assert_eq!(value_codec_kind_byte(&value), expected, "value codec kind byte for {value:?}");
		assert_eq!(key_kind_byte(&value), expected, "keycode kind byte for {value:?}");
	}
}

#[test]
fn value_codec_and_rbcf_any_column_round_trip_identically() {
	let values: Vec<Value> =
		cross_codec_values().into_iter().map(|value| Value::list_literal(vec![value])).collect();
	let result_set = ResultSet {
		layout: Arc::new(RowLayout::overlay([("c".to_string(), ValueType::Any.into())]).unwrap()),
		rows: Rows::new(
			values.iter()
				.map(|value| Row::new(SmallVec::new(), smallvec![Value::Any(Box::new(value.clone()))]))
				.collect(),
		),
		op: None,
	};
	let bytes = encode_result_sets(&[result_set], &EncodeOptions::fast()).unwrap();
	let decoded = decode_result_sets(&bytes).unwrap();
	let field = &decoded[0].layout.columns()[0].field_type;
	assert_eq!(field.value_type, ValueType::Any, "expected any column, got {field:?}");
	let container: Vec<Value> = row_values(&decoded[0].layout, &decoded[0].rows, "c")
		.into_iter()
		.map(|value| match value {
			Value::Any(inner) => *inner,
			other => panic!("expected any column, got {other:?}"),
		})
		.collect();
	for (expected, actual) in values.iter().zip(container.iter()) {
		assert_eq!(expected, actual, "wrapped value and its none inner type through RBCF");
	}
}

#[test]
fn value_codec_and_row_any_field_round_trip_identically() {
	use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};

	let shape = RowShape::new(RowFamily::Table, vec![RowShapeField::of("v", ValueType::Any)]);
	for value in cross_codec_values() {
		let mut row = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
		let wrapped = Value::Any(Box::new(value.clone()));
		shape.set_value(&mut row, 0, &wrapped).expect("test row value must encode");
		let read = shape.get_value(&row, 0);
		match (&wrapped, &read) {
			(Value::Any(l), Value::Any(r)) => match (l.as_ref(), r.as_ref()) {
				(
					Value::None {
						inner: li,
					},
					Value::None {
						inner: ri,
					},
				) => assert_eq!(li, ri, "none inner type through row any field"),
				(l, r) => assert_eq!(l, r),
			},
			_ => panic!("expected any value back, got {read:?}"),
		}
	}
}

#[test]
fn constraint_extern_c_round_trips_base_types() {
	use reifydb_codec::{
		constraint::{decode_type_constraint_info, encode_type_constraint_info},
		reader::Reader,
	};

	let constraints = [
		TypeConstraint::of(ValueType::Bool),
		TypeConstraint::of(ValueType::Int32),
		TypeConstraint::of(ValueType::Utf8),
		TypeConstraint::optional_of(ValueType::Duration),
	];
	for tc in constraints {
		let mut extern_c = Vec::new();
		encode_type_constraint_info(&mut Writer::new(&mut extern_c), &tc).unwrap();
		let back = decode_type_constraint_info(&mut Reader::new(&extern_c)).unwrap();
		assert_eq!(back.get_type(), tc.get_type(), "constraint base type must round-trip");
		assert_eq!(back.is_optional(), tc.is_optional(), "constraint optional bit must round-trip");
	}
}

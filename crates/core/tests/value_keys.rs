// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, Float32Array, Float64Array};
use reifydb_codec::key::{
	column::extend_column_with_direction, serializer::KeySerializer, sort::SortOrder,
	value::extend_value_with_direction,
};
use reifydb_core::value::column::{
	builder::ColumnBuilder,
	key::{extend_key, extend_keys},
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		blob::Blob,
		column_view::ColumnView,
		constraint::{precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		dictionary::DictionaryEntryId,
		duration::Duration,
		enum_variant::EnumVariant,
		time::Time,
		to_value::ToValue,
		value_type::ValueType,
	},
};

fn optional(ty: ValueType) -> ValueType {
	ValueType::Option(Box::new(ty))
}

fn corpus() -> Vec<(ValueType, Vec<Value>)> {
	vec![
		(optional(ValueType::Bool), vec![Value::Bool(false), Value::Bool(true)]),
		(optional(ValueType::Int8), vec![Value::Int8(i8::MIN), Value::Int8(0), Value::Int8(i8::MAX)]),
		(optional(ValueType::Int16), vec![Value::Int16(i16::MIN), Value::Int16(-1), Value::Int16(1)]),
		(optional(ValueType::Int32), vec![Value::Int32(i32::MIN), Value::Int32(-1), Value::Int32(i32::MAX)]),
		(optional(ValueType::Int64), vec![Value::Int64(i64::MIN), Value::Int64(0), Value::Int64(i64::MAX)]),
		(
			optional(ValueType::Int128),
			vec![Value::Int128(i128::MIN), Value::Int128(0), Value::Int128(i128::MAX)],
		),
		(optional(ValueType::Uint8), vec![Value::Uint8(0), Value::Uint8(u8::MAX)]),
		(optional(ValueType::Uint16), vec![Value::Uint16(0), Value::Uint16(u16::MAX)]),
		(optional(ValueType::Uint32), vec![Value::Uint32(0), Value::Uint32(u32::MAX)]),
		(optional(ValueType::Uint64), vec![Value::Uint64(0), Value::Uint64(u64::MAX)]),
		(optional(ValueType::Uint128), vec![Value::Uint128(0), Value::Uint128(u128::MAX)]),
		(optional(ValueType::Float32), vec![(-1.5f32).to_value(), 0.0f32.to_value(), f32::MAX.to_value()]),
		(optional(ValueType::Float64), vec![(-1.5f64).to_value(), 0.0f64.to_value(), f64::MAX.to_value()]),
		(
			optional(ValueType::Utf8),
			vec![
				Value::Utf8(String::new()),
				Value::Utf8("a".to_string()),
				Value::Utf8("a\u{0}b".to_string()),
				Value::Utf8("\u{e9}t\u{e9}".to_string()),
			],
		),
		(
			optional(ValueType::Blob),
			vec![Value::Blob(Blob::new(vec![])), Value::Blob(Blob::new(vec![0x00, 0xff]))],
		),
		(optional(ValueType::Date), vec![Value::Date(Date::new(1969, 12, 31).unwrap())]),
		(optional(ValueType::DateTime), vec![Value::DateTime(DateTime::from_nanos(-1))]),
		(optional(ValueType::Time), vec![Value::Time(Time::from_nanos_since_midnight(1).unwrap())]),
		(optional(ValueType::Duration), vec![Value::Duration(Duration::new(0, 1, 1).unwrap())]),
		(
			optional(ValueType::DictionaryId),
			vec![
				Value::DictionaryId(DictionaryEntryId::U1(7)),
				Value::DictionaryId(DictionaryEntryId::U2(256)),
				Value::DictionaryId(DictionaryEntryId::U8(1 << 40)),
			],
		),
		(
			optional(ValueType::decimal(Precision::new(38), Scale::new(0))),
			vec![
				Value::Decimal(Decimal::parse("-12345").unwrap()),
				Value::Decimal(Decimal::parse("0").unwrap()),
				Value::Decimal(Decimal::parse("7").unwrap()),
			],
		),
		(optional(ValueType::Any), vec![Value::Any(Box::new(Value::Int32(5)))]),
		(
			ValueType::List(Box::new(ValueType::Int32)),
			vec![Value::list(vec![]), Value::list(vec![Value::Int32(1), Value::Int32(2)])],
		),
		(
			ValueType::Record(vec![("a".to_string(), ValueType::Int32)]),
			vec![Value::record(vec![("a".to_string(), Value::Int32(1))])],
		),
	]
}

fn with_columns(mut visit: impl FnMut(&ColumnView)) {
	for (ty, values) in corpus() {
		let optional_column = matches!(ty, ValueType::Option(_));
		let mut builder = ColumnBuilder::with_capacity(ty, values.len() + 1);
		for value in values {
			builder.push_value(value);
		}
		if optional_column {
			builder.push_none();
		}
		let (field, array) = builder.finish("key");
		visit(&ColumnView::try_from((&array, field.as_ref())).unwrap());
	}
	let f32s: ArrayRef = Arc::new(Float32Array::from(vec![Some(-0.0), Some(0.0), Some(f32::NAN), Some(1.5), None]));
	let f64s: ArrayRef = Arc::new(Float64Array::from(vec![Some(-0.0), Some(0.0), Some(f64::NAN), Some(1.5), None]));
	for (array, ty) in [(f32s, ValueType::Float32), (f64s, ValueType::Float64)] {
		let (field, _) = ColumnBuilder::with_capacity(optional(ty), 0).finish("raw");
		visit(&ColumnView::try_from((&array, field.as_ref())).unwrap());
	}
}

fn column_equality_keys(view: &ColumnView) -> Result<Vec<Vec<u8>>, ValueError> {
	let mut rows: Vec<KeySerializer> = (0..view.len()).map(|_| KeySerializer::new()).collect();
	extend_keys(view, &mut rows)?;
	Ok(rows.into_iter().map(|row| row.finish().to_vec()).collect())
}

fn value_equality_keys(view: &ColumnView) -> Result<Vec<Vec<u8>>, ValueError> {
	let key_type = view.base_type();
	(0..view.len())
		.map(|index| {
			let mut row = KeySerializer::new();
			extend_key(&mut row, &view.get_value(index), &key_type)?;
			Ok(row.finish().to_vec())
		})
		.collect()
}

fn column_direction_keys(view: &ColumnView, direction: SortOrder) -> Result<Vec<Vec<u8>>, ValueError> {
	let mut rows: Vec<KeySerializer> = (0..view.len()).map(|_| KeySerializer::new()).collect();
	extend_column_with_direction(view, direction, &mut rows)?;
	Ok(rows.into_iter().map(|row| row.finish().to_vec()).collect())
}

fn value_direction_keys(view: &ColumnView, direction: SortOrder) -> Result<Vec<Vec<u8>>, ValueError> {
	let key_type = view.base_type();
	(0..view.len())
		.map(|index| {
			let mut row = KeySerializer::new();
			extend_value_with_direction(&mut row, &view.get_value(index), &key_type, direction)?;
			Ok(row.finish().to_vec())
		})
		.collect()
}

fn equality_key(value: &Value, key_type: &ValueType) -> Vec<u8> {
	let mut row = KeySerializer::new();
	extend_key(&mut row, value, key_type).unwrap();
	row.finish().to_vec()
}

fn direction_key(value: &Value, key_type: &ValueType, direction: SortOrder) -> Vec<u8> {
	let mut row = KeySerializer::new();
	extend_value_with_direction(&mut row, value, key_type, direction).unwrap();
	row.finish().to_vec()
}

fn decimal(text: &str) -> Value {
	Value::Decimal(Decimal::parse(text).unwrap())
}

#[test]
fn an_equality_key_writes_the_column_key_bytes_for_every_cell() {
	// a byte that differs from the column key splits a group or a join match that matched before the switch.
	with_columns(|view| {
		let column = column_equality_keys(view);
		let value = value_equality_keys(view);
		match (&column, &value) {
			(Ok(column), Ok(value)) => assert_eq!(column, value, "{:?}", view.base_type()),
			(Err(column), Err(value)) => assert_eq!(column.to_string(), value.to_string()),
			_ => panic!("{:?}: column {column:?} against value {value:?}", view.base_type()),
		}
	});
}

#[test]
fn a_none_takes_the_key_column_type_whatever_its_own_inner_type() {
	// a none keyed by its own inner type would split an untyped none from a typed one in distinct and group-by.
	let key_type = ValueType::Int32;
	let untyped = equality_key(&Value::none(), &key_type);
	let typed = equality_key(&Value::none_of(ValueType::Int32), &key_type);
	let other = equality_key(&Value::none_of(ValueType::Utf8), &key_type);
	assert_eq!(untyped, typed);
	assert_eq!(other, typed);
	let mut builder = ColumnBuilder::with_capacity(optional(ValueType::Int32), 1);
	builder.push_none();
	let (field, array) = builder.finish("key");
	let view = ColumnView::try_from((&array, field.as_ref())).unwrap();
	assert_eq!(column_equality_keys(&view).unwrap(), vec![typed]);
}

#[test]
fn decimals_equal_by_value_give_one_equality_key_whatever_their_scale() {
	// a key at the value's own scale would put 1.0 and 1.00 in two groups and fail a join between them.
	let key_type = ValueType::decimal(Precision::new(38), Scale::new(2));
	let one = equality_key(&decimal("1"), &key_type);
	assert_eq!(equality_key(&decimal("1.0"), &key_type), one);
	assert_eq!(equality_key(&decimal("1.00"), &key_type), one);
	assert_eq!(equality_key(&decimal("1.50"), &key_type), equality_key(&decimal("1.5"), &key_type));
	assert_eq!(equality_key(&decimal("0.000"), &key_type), equality_key(&decimal("0"), &key_type));
	assert_ne!(equality_key(&decimal("1.01"), &key_type), one);
	assert_ne!(equality_key(&decimal("10"), &key_type), one);
	assert_ne!(equality_key(&decimal("-1.0"), &key_type), one);
}

#[test]
fn negative_and_positive_zero_give_one_equality_key_and_nan_keys_as_none() {
	// the Value float rule: -0.0 apart from 0.0 or NaN apart from none would split rows Value equality joins.
	assert_eq!(
		equality_key(&(-0.0f32).to_value(), &ValueType::Float32),
		equality_key(&0.0f32.to_value(), &ValueType::Float32)
	);
	assert_eq!(
		equality_key(&(-0.0f64).to_value(), &ValueType::Float64),
		equality_key(&0.0f64.to_value(), &ValueType::Float64)
	);
	assert_eq!(
		equality_key(&f64::NAN.to_value(), &ValueType::Float64),
		equality_key(&Value::none(), &ValueType::Float64)
	);
	assert_ne!(
		equality_key(&f64::MIN_POSITIVE.to_value(), &ValueType::Float64),
		equality_key(&0.0f64.to_value(), &ValueType::Float64)
	);
}

#[test]
fn an_enum_value_is_keyed_by_its_declared_name() {
	// a refused enum fails distinct and sort on a computed enum column, which work today.
	let key_type = ValueType::Enum("color".to_string());
	let red = Value::Enum(EnumVariant::new("color", "Red"));
	let lower_red = Value::Enum(EnumVariant::new("color", "red"));
	let blue = Value::Enum(EnumVariant::new("color", "Blue"));
	assert_eq!(equality_key(&red, &key_type), equality_key(&red.clone(), &key_type));
	assert_ne!(equality_key(&red, &key_type), equality_key(&blue, &key_type));
	assert_ne!(equality_key(&red, &key_type), equality_key(&lower_red, &key_type));
	assert_ne!(equality_key(&red, &key_type), equality_key(&Value::none(), &key_type));
}

#[test]
fn an_any_value_is_refused_as_an_equality_key() {
	// an Any key has no single byte form, so keying it would make equal values look different.
	let mut row = KeySerializer::new();
	let error = extend_key(&mut row, &Value::Any(Box::new(Value::Int32(1))), &ValueType::Any).unwrap_err();
	assert!(error.to_string().contains("SERDE_003"), "{error}");
}

#[test]
fn a_direction_key_writes_the_column_key_bytes_for_every_cell_in_both_orders() {
	// stored sort keys were written by the column encoder; one differing byte strands a sorted view row.
	with_columns(|view| {
		for direction in [SortOrder::Asc, SortOrder::Desc] {
			let column = column_direction_keys(view, direction);
			let value = value_direction_keys(view, direction);
			match (&column, &value) {
				(Ok(column), Ok(value)) => {
					assert_eq!(column, value, "{:?} {direction:?}", view.base_type())
				}
				(Err(column), Err(value)) => assert_eq!(column.to_string(), value.to_string()),
				_ => panic!(
					"{:?} {direction:?}: column {column:?} against value {value:?}",
					view.base_type()
				),
			}
		}
	});
}

#[test]
fn enum_direction_keys_order_by_declared_name_with_nones_last_ascending() {
	// a sort on a computed enum column ranks names in plain byte order, no case folding, none last ascending.
	let key_type = ValueType::Enum("color".to_string());
	let values = [
		Value::Enum(EnumVariant::new("color", "beta")),
		Value::none(),
		Value::Enum(EnumVariant::new("color", "Zeta")),
		Value::Enum(EnumVariant::new("color", "alpha")),
		Value::Enum(EnumVariant::new("color", "Alpha")),
		Value::Enum(EnumVariant::new("color", "alphabet")),
	];
	let order = |direction: SortOrder| {
		let mut keyed: Vec<(Vec<u8>, String)> = values
			.iter()
			.map(|value| (direction_key(value, &key_type, direction), value.to_string()))
			.collect();
		keyed.sort();
		keyed.into_iter().map(|(_, name)| name).collect::<Vec<_>>()
	};
	let none = Value::none().to_string();
	assert_eq!(order(SortOrder::Asc), vec!["Alpha", "Zeta", "alpha", "alphabet", "beta", none.as_str()]);
	assert_eq!(order(SortOrder::Desc), vec![none.as_str(), "beta", "alphabet", "alpha", "Zeta", "Alpha"]);
}

#[test]
fn a_none_direction_key_takes_the_key_column_type_whatever_its_own_inner_type() {
	// a none keyed by its own inner type writes bytes no stored sort key holds for that column.
	for direction in [SortOrder::Asc, SortOrder::Desc] {
		let typed = direction_key(&Value::none_of(ValueType::Int32), &ValueType::Int32, direction);
		assert_eq!(direction_key(&Value::none(), &ValueType::Int32, direction), typed);
		assert_eq!(direction_key(&Value::none_of(ValueType::Utf8), &ValueType::Int32, direction), typed);
	}
}

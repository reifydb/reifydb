// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::{serializer::KeySerializer, sort::SortOrder, value::extend_value_with_direction};
use reifydb_model::value::key::extend_key;
use reifydb_value::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	decimal::Decimal,
	enum_variant::EnumVariant,
	to_value::ToValue,
	value_type::{ValueType, interned::Interned},
};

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
fn a_none_takes_the_key_column_type_whatever_its_own_inner_type() {
	// a none keyed by its own inner type would split an untyped none from a typed one in distinct and group-by.
	let key_type = ValueType::Int32;
	let untyped = equality_key(&Value::none(), &key_type);
	let typed = equality_key(&Value::none_of(ValueType::Int32), &key_type);
	let other = equality_key(&Value::none_of(ValueType::Utf8), &key_type);
	assert_eq!(untyped, typed);
	assert_eq!(other, typed);
}

#[test]
fn a_none_under_an_any_key_keeps_its_own_inner_type() {
	// an any key has no column type to give, so nones of different inner types must key apart.
	let int32 = equality_key(&Value::none_of(ValueType::Int32), &ValueType::Any);
	let utf8 = equality_key(&Value::none_of(ValueType::Utf8), &ValueType::Any);
	let plain = equality_key(&Value::none(), &ValueType::Any);
	assert_ne!(int32, utf8);
	assert_ne!(plain, int32);
	assert_ne!(plain, utf8);
	assert_eq!(int32, equality_key(&Value::none_of(ValueType::Int32), &ValueType::Any));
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
	let key_type = ValueType::enum_named("color");
	let red = Value::Enum(EnumVariant::new(Interned::of("color".to_string()), "Red"));
	let lower_red = Value::Enum(EnumVariant::new(Interned::of("color".to_string()), "red"));
	let blue = Value::Enum(EnumVariant::new(Interned::of("color".to_string()), "Blue"));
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
fn enum_direction_keys_order_by_declared_name_with_nones_last_ascending() {
	// a sort on a computed enum column ranks names in plain byte order, no case folding, none last ascending.
	let key_type = ValueType::enum_named("color");
	let values = [
		Value::Enum(EnumVariant::new(Interned::of("color".to_string()), "beta")),
		Value::none(),
		Value::Enum(EnumVariant::new(Interned::of("color".to_string()), "Zeta")),
		Value::Enum(EnumVariant::new(Interned::of("color".to_string()), "alpha")),
		Value::Enum(EnumVariant::new(Interned::of("color".to_string()), "Alpha")),
		Value::Enum(EnumVariant::new(Interned::of("color".to_string()), "alphabet")),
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

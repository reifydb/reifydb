// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	date::Date,
	decimal::Decimal,
	ordered_f32::OrderedF32,
	ordered_f64::OrderedF64,
	value_type::ValueType,
};

use super::{BoundOp, ColumnBound, ValueRange, bound_value};

fn range(min: Value, max: Value) -> ValueRange {
	ValueRange {
		min,
		max,
	}
}

fn bound(op: BoundOp, value: Value) -> ColumnBound {
	ColumnBound {
		column: "x".to_string(),
		op,
		value,
	}
}

fn float64(value: f64) -> Value {
	Value::Float64(OrderedF64::try_from(value).unwrap())
}

#[test]
fn test_range_skips_none_values() {
	// A none counted as a value would widen max to none and block every later prune.
	let values = vec![
		Value::none_of(ValueType::Int32),
		Value::Int32(5),
		Value::Int32(-3),
		Value::none_of(ValueType::Int32),
	];
	assert_eq!(ValueRange::build(&ValueType::Int32, values), Some(range(Value::Int32(-3), Value::Int32(5))));
}

#[test]
fn test_all_none_column_has_no_range() {
	// An all-none chunk must carry no range, otherwise a bound would compare against none.
	let values = vec![Value::none_of(ValueType::Int32); 3];
	assert_eq!(ValueRange::build(&ValueType::Int32, values), None);
}

#[test]
fn test_unordered_types_have_no_range() {
	// Bool and blob ranges would prune by an order no filter uses.
	assert_eq!(ValueRange::build(&ValueType::Bool, vec![Value::Bool(true)]), None);
	assert_eq!(ValueRange::build(&ValueType::Blob, vec![]), None);
}

#[test]
fn test_each_op_excludes_exactly_the_ranges_that_cannot_match() {
	// An off-by-one at an edge would drop a block whose boundary row matches.
	let block = range(Value::Int64(10), Value::Int64(20));
	let cases = [
		(BoundOp::Equal, 9, true),
		(BoundOp::Equal, 10, false),
		(BoundOp::Equal, 20, false),
		(BoundOp::Equal, 21, true),
		(BoundOp::LessThan, 10, true),
		(BoundOp::LessThan, 11, false),
		(BoundOp::LessThanEqual, 9, true),
		(BoundOp::LessThanEqual, 10, false),
		(BoundOp::GreaterThan, 20, true),
		(BoundOp::GreaterThan, 19, false),
		(BoundOp::GreaterThanEqual, 21, true),
		(BoundOp::GreaterThanEqual, 20, false),
	];
	for (op, value, excluded) in cases {
		assert_eq!(bound(op, Value::Int64(value)).excludes(&block), excluded, "{op:?} {value}");
	}
}

#[test]
fn test_a_bound_of_another_type_never_excludes() {
	// Comparing across variants uses the enum order, not the value order, so it must never prune.
	let block = range(Value::Int64(10), Value::Int64(20));
	assert!(!bound(BoundOp::GreaterThan, Value::Uint64(100)).excludes(&block));
}

#[test]
fn test_reversed_op_mirrors_the_comparison() {
	// A constant on the left flips the op, so 5 < x must become x > 5.
	assert_eq!(BoundOp::LessThan.reversed(), BoundOp::GreaterThan);
	assert_eq!(BoundOp::GreaterThanEqual.reversed(), BoundOp::LessThanEqual);
	assert_eq!(BoundOp::Equal.reversed(), BoundOp::Equal);
}

#[test]
fn test_integer_constants_convert_exactly_or_not_at_all() {
	// A wrapped or clamped constant would prune blocks the filter still matches.
	assert_eq!(bound_value(Value::Int32(21_000_000), &ValueType::Uint64), Some(Value::Uint64(21_000_000)));
	assert_eq!(bound_value(Value::Int8(-1), &ValueType::Uint64), None);
	assert_eq!(bound_value(Value::Int32(300), &ValueType::Int8), None);
	assert_eq!(bound_value(Value::Uint128(u128::MAX), &ValueType::Int128), None);
}

#[test]
fn test_a_fractional_constant_on_an_integer_column_gives_no_bound() {
	// The filter compares 1.5 exactly, so no integer stands in for it.
	assert_eq!(bound_value(Value::Decimal(Decimal::parse("1.5").unwrap()), &ValueType::Int64), None);
}

#[test]
fn test_float_bounds_follow_the_widened_comparison() {
	// A float32 column compares through f64, so an inexact f32 bound would shift the edge.
	assert_eq!(
		bound_value(Value::Decimal(Decimal::parse("0.5").unwrap()), &ValueType::Float64),
		Some(float64(0.5))
	);
	assert_eq!(bound_value(Value::Int32(3), &ValueType::Float64), Some(float64(3.0)));
	assert_eq!(
		bound_value(Value::Decimal(Decimal::parse("0.5").unwrap()), &ValueType::Float32),
		Some(Value::Float32(OrderedF32::try_from(0.5f32).unwrap()))
	);
	assert_eq!(bound_value(Value::Decimal(Decimal::parse("0.1").unwrap()), &ValueType::Float32), None);
}

#[test]
fn test_decimal_columns_take_integer_and_decimal_constants() {
	// Decimal order is numeric across scales, so an integer constant is a valid decimal bound.
	let ty = ValueType::Decimal {
		precision: Precision::new(10),
		scale: Scale::new(2),
	};
	assert_eq!(bound_value(Value::Int32(7), &ty), Some(Value::Decimal(Decimal::from_i128(7))));
	assert_eq!(bound_value(Value::Float64(OrderedF64::try_from(1.0).unwrap()), &ty), None);
}

#[test]
fn test_temporal_and_text_bounds_need_the_same_type() {
	// The binder refuses a date against a datetime, so no cross-type temporal bound may exist.
	let date = Value::Date(Date::new(2026, 1, 1).unwrap());
	assert_eq!(bound_value(date.clone(), &ValueType::Date), Some(date.clone()));
	assert_eq!(bound_value(date, &ValueType::DateTime), None);
	assert_eq!(bound_value(Value::Utf8("a".into()), &ValueType::Utf8), Some(Value::Utf8("a".into())));
	assert_eq!(bound_value(Value::Utf8("a".into()), &ValueType::Bool), None);
	assert_eq!(bound_value(Value::none_of(ValueType::Int32), &ValueType::Int32), None);
}

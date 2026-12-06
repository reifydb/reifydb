// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::value::{ordered_f32::OrderedF32, ordered_f64::OrderedF64};

fn int32(v: i32) -> Value {
	Value::Int32(v)
}
fn int16(v: i16) -> Value {
	Value::Int16(v)
}
fn uint32(v: u32) -> Value {
	Value::Uint32(v)
}
fn dec(v: i64) -> Value {
	Value::Decimal(Decimal::from(v))
}

#[test]
fn add_int_pair_promotes_to_int128() {
	assert_eq!(int16(3).checked_add(&int32(4)), Some(Value::Int128(7)));
	assert_eq!(int32(3).checked_add(&int32(4)), Some(Value::Int128(7)));
}

#[test]
fn add_uint_pair_promotes_to_uint128() {
	assert_eq!(uint32(3).checked_add(&uint32(4)), Some(Value::Uint128(7)));
}

#[test]
fn add_float_pair_is_float64() {
	let out = Value::Float64(OrderedF64::try_from(1.5).unwrap())
		.checked_add(&Value::Float32(OrderedF32::try_from(2.5f32).unwrap()));
	assert_eq!(out, Some(Value::Float64(OrderedF64::try_from(4.0).unwrap())));
}

#[test]
fn add_decimal_pair_is_decimal() {
	assert_eq!(dec(3).checked_add(&dec(4)), Some(Value::Decimal(Decimal::from(7i64))));
}

#[test]
fn mixed_int_decimal_is_decimal() {
	assert_eq!(int32(3).checked_add(&dec(4)), Some(Value::Decimal(Decimal::from(7i64))));
}

#[test]
fn int_div_is_decimal_exact() {
	let got = int32(3).checked_div(&int32(2)).unwrap();
	assert_eq!(got, Value::Decimal(Decimal::from(3i64).checked_div(&Decimal::from(2i64)).unwrap()));
	assert_ne!(got, Value::Decimal(Decimal::from(1i64)));
}

#[test]
fn float_div_stays_float64() {
	let three = Value::Float64(OrderedF64::try_from(3.0).unwrap());
	let two = Value::Float64(OrderedF64::try_from(2.0).unwrap());
	assert_eq!(three.checked_div(&two), Some(Value::Float64(OrderedF64::try_from(1.5).unwrap())));
}

#[test]
fn none_propagates_with_promoted_inner() {
	let got = Value::none_of(ValueType::Int32).checked_add(&int32(5));
	assert_eq!(
		got,
		Some(Value::None {
			inner: ValueType::promote(ValueType::Int32, ValueType::Int32)
		})
	);
	assert!(matches!(got, Some(Value::None { .. })));
	assert!(matches!(int32(5).checked_add(&Value::none_of(ValueType::Int32)), Some(Value::None { .. })));
	assert!(matches!(
		Value::none_of(ValueType::Int32).checked_add(&Value::none_of(ValueType::Int64)),
		Some(Value::None { .. })
	));
}

#[test]
fn overflow_checked_saturating_wrapping() {
	let max = Value::Int128(i128::MAX);
	let one = Value::Int128(1);
	assert_eq!(max.checked_add(&one), None);
	assert_eq!(max.saturating_add(&one), Value::Int128(i128::MAX));
	assert_eq!(max.wrapping_add(&one), Value::Int128(i128::MIN));
}

#[test]
fn div_by_zero_is_none() {
	assert_eq!(int32(3).checked_div(&int32(0)), None);
	assert_eq!(dec(3).checked_div(&dec(0)), None);
	let one = Value::Float64(OrderedF64::try_from(1.0).unwrap());
	let zero = Value::Float64(OrderedF64::try_from(0.0).unwrap());
	assert_eq!(one.checked_div(&zero), None);
}

#[test]
fn is_zero_per_variant() {
	assert!(SafeDiv::is_zero(&int32(0)));
	assert!(!SafeDiv::is_zero(&int32(1)));
	assert!(SafeDiv::is_zero(&dec(0)));
	assert!(!SafeDiv::is_zero(&dec(5)));
	assert!(!SafeDiv::is_zero(&Value::none_of(ValueType::Int32)));
	assert!(!SafeDiv::is_zero(&Value::Bool(true)));
}

#[test]
fn non_numeric_operand_is_none() {
	assert_eq!(int32(3).checked_add(&Value::Bool(true)), None);
	assert_eq!(Value::Utf8("x".into()).checked_add(&int32(3)), None);
}

#[test]
fn retraction_invariant_exact_for_integers() {
	let cases = [(int32(100), int32(7)), (int16(30), int32(9)), (uint32(50), uint32(8)), (dec(1000), dec(123))];
	for (r, x) in cases {
		let added = r.checked_add(&x).unwrap();
		let restored = added.checked_sub(&x).unwrap();

		let twice = restored.checked_add(&x).unwrap();
		assert_eq!(added, twice, "add/sub must invert for {r:?} - {x:?}");
	}
}

#[test]
fn retraction_float_within_tolerance() {
	let r = Value::Float64(OrderedF64::try_from(0.1).unwrap());
	let x = Value::Float64(OrderedF64::try_from(0.2).unwrap());
	let restored = r.checked_add(&x).unwrap().checked_sub(&x).unwrap();
	if let Value::Float64(v) = restored {
		assert!((v.value() - 0.1).abs() < 1e-9, "float retraction drift too large: {}", v.value());
	} else {
		panic!("expected Float64, got {restored:?}");
	}
}

#[test]
fn nan_result_is_none_float64() {
	let inf = Value::Float64(OrderedF64::try_from(f64::MAX).unwrap());
	assert_eq!(inf.checked_mul(&inf), None);
}

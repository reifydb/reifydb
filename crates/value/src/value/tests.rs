// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, str::FromStr};

use ::uuid::Uuid as StdUuid;
use arrow_buffer::i256;
use postcard::{from_bytes, to_allocvec};

use super::*;
use crate::value::{
	blob::Blob,
	date::Date,
	datetime::DateTime,
	decimal::Decimal,
	dictionary::DictionaryEntryId,
	duration::Duration,
	identity::IdentityId,
	ordered_f32::OrderedF32,
	ordered_f64::OrderedF64,
	time::Time,
	uuid::{Uuid4, Uuid7},
};

#[test]
fn to_usize_uint8() {
	assert_eq!(Value::uint8(42u8).to_usize(), Some(42));
}

#[test]
fn to_usize_uint16() {
	assert_eq!(Value::uint16(1000u16).to_usize(), Some(1000));
}

#[test]
fn to_usize_uint32() {
	assert_eq!(Value::uint32(100_000u32).to_usize(), Some(100_000));
}

#[test]
fn to_usize_uint64() {
	assert_eq!(Value::uint64(1_000_000u64).to_usize(), Some(1_000_000));
}

#[test]
fn to_usize_uint128() {
	assert_eq!(Value::Uint128(500u128).to_usize(), Some(500));
}

#[test]
fn to_usize_int8() {
	assert_eq!(Value::int8(100i8).to_usize(), Some(100));
}

#[test]
fn to_usize_int16() {
	assert_eq!(Value::int16(5000i16).to_usize(), Some(5000));
}

#[test]
fn to_usize_int32() {
	assert_eq!(Value::int32(50_000i32).to_usize(), Some(50_000));
}

#[test]
fn to_usize_int64() {
	assert_eq!(Value::int64(1_000_000i64).to_usize(), Some(1_000_000));
}

#[test]
fn to_usize_int128() {
	assert_eq!(Value::Int128(999i128).to_usize(), Some(999));
}

#[test]
fn to_usize_float32() {
	assert_eq!(Value::float32(42.0f32).to_usize(), Some(42));
}

#[test]
fn to_usize_float64() {
	assert_eq!(Value::float64(42.0f64).to_usize(), Some(42));
}

#[test]
fn to_usize_decimal() {
	assert_eq!(Value::Decimal(Decimal::from_i64(42)).to_usize(), Some(42));
}

#[test]
fn to_usize_int8_negative() {
	assert_eq!(Value::int8(-1i8).to_usize(), None);
}

#[test]
fn to_usize_int16_negative() {
	assert_eq!(Value::int16(-100i16).to_usize(), None);
}

#[test]
fn to_usize_int32_negative() {
	assert_eq!(Value::int32(-1i32).to_usize(), None);
}

#[test]
fn to_usize_int64_negative() {
	assert_eq!(Value::int64(-1i64).to_usize(), None);
}

#[test]
fn to_usize_int128_negative() {
	assert_eq!(Value::Int128(-1i128).to_usize(), None);
}

#[test]
fn to_usize_float32_negative() {
	assert_eq!(Value::float32(-1.0f32).to_usize(), None);
}

#[test]
fn to_usize_float64_negative() {
	assert_eq!(Value::float64(-1.0f64).to_usize(), None);
}

#[test]
fn to_usize_zero() {
	assert_eq!(Value::uint8(0u8).to_usize(), Some(0));
}

#[test]
fn to_usize_int8_zero() {
	assert_eq!(Value::int8(0i8).to_usize(), Some(0));
}

#[test]
fn to_usize_float32_zero() {
	assert_eq!(Value::float32(0.0f32).to_usize(), Some(0));
}

#[test]
fn to_usize_boolean_none() {
	assert_eq!(Value::bool(true).to_usize(), None);
}

#[test]
fn to_usize_utf8_integer() {
	assert_eq!(Value::utf8("42").to_usize(), Some(42));
}

#[test]
fn to_usize_utf8_float() {
	assert_eq!(Value::utf8("3.7").to_usize(), Some(3));
}

#[test]
fn to_usize_utf8_negative() {
	assert_eq!(Value::utf8("-5").to_usize(), None);
}

#[test]
fn to_usize_utf8_negative_float() {
	assert_eq!(Value::utf8("-1.5").to_usize(), None);
}

#[test]
fn to_usize_utf8_whitespace() {
	assert_eq!(Value::utf8("  42  ").to_usize(), Some(42));
}

#[test]
fn to_usize_utf8_zero() {
	assert_eq!(Value::utf8("0").to_usize(), Some(0));
}

#[test]
fn to_usize_utf8_non_numeric() {
	assert_eq!(Value::utf8("hello").to_usize(), None);
}

#[test]
fn to_usize_utf8_empty() {
	assert_eq!(Value::utf8("").to_usize(), None);
}

#[test]
fn to_usize_none_none() {
	assert_eq!(Value::none().to_usize(), None);
}

#[test]
fn to_usize_float64_fractional() {
	assert_eq!(Value::float64(3.7f64).to_usize(), Some(3));
}

#[test]
fn to_usize_decimal_fractional() {
	assert_eq!(Value::Decimal(Decimal::from_str("3.7").unwrap()).to_usize(), Some(3));
}

#[test]
fn test_none_with_same_inner_type_are_equal() {
	assert_eq!(Value::none_of(ValueType::Duration), Value::none_of(ValueType::Duration));
}

#[test]
fn test_none_with_different_inner_type_are_not_equal() {
	assert_ne!(Value::none_of(ValueType::Duration), Value::none_of(ValueType::Bool));
}

#[test]
fn test_none_with_different_nesting_depth_are_not_equal() {
	let option_duration = Value::none_of(ValueType::Option(Box::new(ValueType::Duration)));
	let duration = Value::none_of(ValueType::Duration);
	assert_ne!(option_duration, duration);
}

#[test]
fn test_none_any_is_not_equal_to_none_of_concrete_type() {
	assert_ne!(Value::none(), Value::none_of(ValueType::Duration));
}

#[test]
fn test_value_every_arm_round_trips() {
	let values = vec![
		Value::None {
			inner: ValueType::Utf8,
		},
		Value::Bool(true),
		Value::Float32(OrderedF32::try_from(1.5f32).unwrap()),
		Value::Float64(OrderedF64::try_from(-2.25f64).unwrap()),
		Value::Int8(-8),
		Value::Int16(-1_600),
		Value::Int32(-320_000),
		Value::Int64(-64_000_000_000),
		Value::Int128(i128::MIN),
		Value::Utf8("state".to_string()),
		Value::Uint8(8),
		Value::Uint16(1_600),
		Value::Uint32(320_000),
		Value::Uint64(64_000_000_000),
		Value::Uint128(u128::MAX),
		Value::Date(Date::new(2026, 7, 20).unwrap()),
		Value::DateTime(DateTime::new(2026, 7, 20, 12, 34, 56, 789).unwrap()),
		Value::Time(Time::new(23, 59, 59, 1).unwrap()),
		Value::Duration(Duration::new(1, 2, 3).unwrap()),
		Value::IdentityId(IdentityId(Uuid7(StdUuid::from_bytes([
			0x01, 0x8F, 0x2A, 0x3B, 0x4C, 0x5D, 0x70, 0x07, 0x80, 0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07,
		])))),
		Value::Uuid4(Uuid4(StdUuid::from_u128(4))),
		Value::Uuid7(Uuid7(StdUuid::from_u128(77))),
		Value::Blob(Blob::new(vec![1, 2, 3])),
		Value::Decimal(Decimal::from_parts(i256::from_i128(-12345), 3).unwrap()),
		Value::Any(Box::new(Value::Bool(false))),
		Value::DictionaryId(DictionaryEntryId::U16(u128::MAX)),
		Value::Type(ValueType::Record(vec![("k".to_string(), ValueType::Int32)])),
		Value::List(vec![Value::Int32(1), Value::Utf8("x".to_string())]),
		Value::Record(vec![("k".to_string(), Value::Int64(9))]),
		Value::Tuple(vec![
			Value::Bool(true),
			Value::None {
				inner: ValueType::Any,
			},
		]),
	];

	let bytes = to_allocvec(&values).unwrap();
	let restored: Vec<Value> = from_bytes(&bytes).unwrap();
	assert_eq!(restored, values);
}

#[test]
fn dictionary_ids_order_by_number_then_width_consistent_with_equality() {
	let id = |entry| Value::DictionaryId(entry);
	assert_eq!(id(DictionaryEntryId::U8(1)).cmp(&id(DictionaryEntryId::U1(5))), Ordering::Less);
	assert_eq!(id(DictionaryEntryId::U2(300)).cmp(&id(DictionaryEntryId::U4(1))), Ordering::Greater);
	assert_ne!(id(DictionaryEntryId::U1(1)), id(DictionaryEntryId::U4(1)));
	assert_eq!(id(DictionaryEntryId::U1(1)).cmp(&id(DictionaryEntryId::U4(1))), Ordering::Less);
	assert_eq!(id(DictionaryEntryId::U4(1)).cmp(&id(DictionaryEntryId::U4(1))), Ordering::Equal);
}

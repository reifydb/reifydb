// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::value::{ordered_f32::OrderedF32, ordered_f64::OrderedF64};

#[test]
fn test_try_from_value_primitives() {
	assert_eq!(bool::try_from_value(&Value::Bool(true)), Ok(true));
	assert_eq!(bool::try_from_value(&Value::Bool(false)), Ok(false));
	assert!(bool::try_from_value(&Value::Int32(42)).is_err());

	assert_eq!(i8::try_from_value(&Value::Int8(42)), Ok(42i8));
	assert_eq!(i16::try_from_value(&Value::Int16(1234)), Ok(1234i16));
	assert_eq!(i32::try_from_value(&Value::Int32(123456)), Ok(123456i32));
	assert_eq!(i64::try_from_value(&Value::Int64(1234567890)), Ok(1234567890i64));

	assert_eq!(u8::try_from_value(&Value::Uint8(42)), Ok(42u8));
	assert_eq!(u16::try_from_value(&Value::Uint16(1234)), Ok(1234u16));
	assert_eq!(u32::try_from_value(&Value::Uint32(123456)), Ok(123456u32));
	assert_eq!(u64::try_from_value(&Value::Uint64(1234567890)), Ok(1234567890u64));

	assert_eq!(String::try_from_value(&Value::Utf8("hello".to_string())), Ok("hello".to_string()));
}

#[test]
fn test_from_value_undefined() {
	assert_eq!(bool::from_value(&Value::none()), None);
	assert_eq!(i32::from_value(&Value::none()), None);
	assert_eq!(String::from_value(&Value::none()), None);

	assert_eq!(bool::from_value(&Value::Int32(42)), None);
	assert_eq!(i32::from_value(&Value::Bool(true)), None);
}

#[test]
fn test_try_from_value_coerce_i64() {
	assert_eq!(i64::try_from_value_coerce(&Value::Int8(42)), Ok(42i64));
	assert_eq!(i64::try_from_value_coerce(&Value::Int16(1234)), Ok(1234i64));
	assert_eq!(i64::try_from_value_coerce(&Value::Int32(123456)), Ok(123456i64));
	assert_eq!(i64::try_from_value_coerce(&Value::Int64(1234567890)), Ok(1234567890i64));
	assert_eq!(i64::try_from_value_coerce(&Value::Uint32(42)), Ok(42i64));

	assert!(i64::try_from_value_coerce(&Value::Uint64(u64::MAX)).is_err());
	assert!(i64::try_from_value_coerce(&Value::Bool(true)).is_err());
}

#[test]
fn test_try_from_value_coerce_u64() {
	assert_eq!(u64::try_from_value_coerce(&Value::Uint8(42)), Ok(42u64));
	assert_eq!(u64::try_from_value_coerce(&Value::Uint16(1234)), Ok(1234u64));
	assert_eq!(u64::try_from_value_coerce(&Value::Uint32(123456)), Ok(123456u64));
	assert_eq!(u64::try_from_value_coerce(&Value::Uint64(1234567890)), Ok(1234567890u64));

	assert_eq!(u64::try_from_value_coerce(&Value::Int32(42)), Ok(42u64));

	assert!(u64::try_from_value_coerce(&Value::Int32(-42)).is_err());
}

#[test]
fn test_try_from_value_coerce_f64() {
	let f4 = OrderedF32::try_from(3.14f32).unwrap();
	let f8 = OrderedF64::try_from(3.14159f64).unwrap();
	assert!((f64::try_from_value_coerce(&Value::Float32(f4)).unwrap() - 3.14).abs() < 0.01);
	assert!((f64::try_from_value_coerce(&Value::Float64(f8)).unwrap() - 3.14159).abs() < 0.00001);

	assert_eq!(f64::try_from_value_coerce(&Value::Int32(42)), Ok(42.0f64));
	assert_eq!(f64::try_from_value_coerce(&Value::Uint32(42)), Ok(42.0f64));
}

#[test]
fn test_from_value_coerce_undefined() {
	assert_eq!(i64::from_value_coerce(&Value::none()), None);
	assert_eq!(u64::from_value_coerce(&Value::none()), None);
	assert_eq!(f64::from_value_coerce(&Value::none()), None);
}

#[test]
fn test_try_from_value_coerce_temporal_parses_strings() {
	assert_eq!(
		Duration::try_from_value_coerce(&Value::Utf8("1s".to_string())),
		Ok(Duration::from_seconds(1).unwrap())
	);
	assert_eq!(
		Duration::try_from_value_coerce(&Value::Utf8("5m".to_string())),
		Ok(Duration::from_minutes(5).unwrap())
	);
	assert_eq!(
		Duration::try_from_value_coerce(&Value::Utf8("PT1M".to_string())),
		Ok(Duration::from_minutes(1).unwrap())
	);

	let d = Duration::from_seconds(60).unwrap();
	assert_eq!(Duration::try_from_value_coerce(&Value::Duration(d)), Ok(d));

	assert_eq!(
		Date::try_from_value_coerce(&Value::Utf8("2024-01-15".to_string())),
		Ok(Date::new(2024, 1, 15).unwrap())
	);
	assert_eq!(
		DateTime::try_from_value_coerce(&Value::Utf8("2024-01-15T10:30:00".to_string())),
		Ok(DateTime::from_ymd_hms(2024, 1, 15, 10, 30, 0).unwrap())
	);
	assert_eq!(
		Time::try_from_value_coerce(&Value::Utf8("10:30:00".to_string())),
		Ok(Time::new(10, 30, 0, 0).unwrap())
	);
}

#[test]
fn test_try_from_value_coerce_temporal_rejects_non_literals() {
	assert!(Duration::try_from_value_coerce(&Value::Uint64(60)).is_err());
	assert!(Duration::try_from_value_coerce(&Value::Int32(1)).is_err());

	assert!(Duration::try_from_value_coerce(&Value::Utf8("notaduration".to_string())).is_err());
	assert!(Duration::try_from_value_coerce(&Value::Time(Time::new(1, 0, 0, 0).unwrap())).is_err());
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	fragment::Fragment,
	value::{
		Value,
		date::Date,
		datetime::DateTime,
		duration::Duration,
		temporal::parse::{
			date::parse_date, datetime::parse_datetime, duration::parse_duration, time::parse_time,
		},
		time::Time,
		try_from::{FromValueError, TryFromValueCoerce},
		value_type::ValueType,
	},
};

macro_rules! coerce_temporal {
	($t:ty, $variant:ident, $parse:path, $expected:expr) => {
		impl TryFromValueCoerce for $t {
			fn try_from_value_coerce(value: &Value) -> Result<Self, FromValueError> {
				match value {
					Value::$variant(v) => Ok(*v),
					Value::Utf8(s) => $parse(Fragment::internal(s)).map_err(|_| {
						FromValueError::TypeMismatch {
							expected: $expected,
							found: ValueType::Utf8,
						}
					}),
					_ if value.is_none() => Err(FromValueError::NoneValue {
						expected: $expected,
					}),
					_ => Err(FromValueError::TypeMismatch {
						expected: $expected,
						found: value.get_type(),
					}),
				}
			}
		}
	};
}

coerce_temporal!(Date, Date, parse_date, ValueType::Date);
coerce_temporal!(DateTime, DateTime, parse_datetime, ValueType::DateTime);
coerce_temporal!(Time, Time, parse_time, ValueType::Time);
coerce_temporal!(Duration, Duration, parse_duration, ValueType::Duration);

macro_rules! coerce_int {
	($t:ty, $expected:expr, $name:literal) => {
		impl TryFromValueCoerce for $t {
			fn try_from_value_coerce(value: &Value) -> Result<Self, FromValueError> {
				let out_of_range = |repr: String| FromValueError::OutOfRange {
					value: repr,
					target_type: $name,
				};
				match value {
					Value::Int8(v) => <$t>::try_from(*v).map_err(|_| out_of_range(v.to_string())),
					Value::Int16(v) => <$t>::try_from(*v).map_err(|_| out_of_range(v.to_string())),
					Value::Int32(v) => <$t>::try_from(*v).map_err(|_| out_of_range(v.to_string())),
					Value::Int64(v) => <$t>::try_from(*v).map_err(|_| out_of_range(v.to_string())),
					Value::Int128(v) => <$t>::try_from(*v).map_err(|_| out_of_range(v.to_string())),
					Value::Uint8(v) => <$t>::try_from(*v).map_err(|_| out_of_range(v.to_string())),
					Value::Uint16(v) => <$t>::try_from(*v).map_err(|_| out_of_range(v.to_string())),
					Value::Uint32(v) => <$t>::try_from(*v).map_err(|_| out_of_range(v.to_string())),
					Value::Uint64(v) => <$t>::try_from(*v).map_err(|_| out_of_range(v.to_string())),
					Value::Uint128(v) => {
						<$t>::try_from(*v).map_err(|_| out_of_range(v.to_string()))
					}
					_ if value.is_none() => Err(FromValueError::NoneValue {
						expected: $expected,
					}),
					_ => Err(FromValueError::TypeMismatch {
						expected: $expected,
						found: value.get_type(),
					}),
				}
			}
		}
	};
}

coerce_int!(i8, ValueType::Int8, "i8");
coerce_int!(i16, ValueType::Int16, "i16");
coerce_int!(i32, ValueType::Int32, "i32");
coerce_int!(i64, ValueType::Int64, "i64");
coerce_int!(i128, ValueType::Int128, "i128");
coerce_int!(u8, ValueType::Uint8, "u8");
coerce_int!(u16, ValueType::Uint16, "u16");
coerce_int!(u32, ValueType::Uint32, "u32");
coerce_int!(u64, ValueType::Uint64, "u64");
coerce_int!(u128, ValueType::Uint128, "u128");
coerce_int!(usize, ValueType::Uint64, "usize");

impl TryFromValueCoerce for f32 {
	fn try_from_value_coerce(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Float32(v) => Ok(v.value()),
			Value::Float64(v) => Ok(v.value() as f32),
			Value::Decimal(v) => Ok(v.to_f32()),

			Value::Int8(v) => Ok(*v as f32),
			Value::Int16(v) => Ok(*v as f32),
			Value::Int32(v) => Ok(*v as f32),
			Value::Int64(v) => Ok(*v as f32),
			Value::Int128(v) => Ok(*v as f32),
			Value::Uint8(v) => Ok(*v as f32),
			Value::Uint16(v) => Ok(*v as f32),
			Value::Uint32(v) => Ok(*v as f32),
			Value::Uint64(v) => Ok(*v as f32),
			Value::Uint128(v) => Ok(*v as f32),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Float32,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Float32,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValueCoerce for f64 {
	fn try_from_value_coerce(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Float32(v) => Ok(v.value() as f64),
			Value::Float64(v) => Ok(v.value()),
			Value::Decimal(v) => Ok(v.to_f64()),

			Value::Int8(v) => Ok(*v as f64),
			Value::Int16(v) => Ok(*v as f64),
			Value::Int32(v) => Ok(*v as f64),
			Value::Int64(v) => Ok(*v as f64),
			Value::Int128(v) => Ok(*v as f64),
			Value::Uint8(v) => Ok(*v as f64),
			Value::Uint16(v) => Ok(*v as f64),
			Value::Uint32(v) => Ok(*v as f64),
			Value::Uint64(v) => Ok(*v as f64),
			Value::Uint128(v) => Ok(*v as f64),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Float64,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Float64,
				found: value.get_type(),
			}),
		}
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error,
	fmt::{self, Display, Formatter},
};

use crate::value::{
	Value,
	blob::Blob,
	date::Date,
	datetime::DateTime,
	decimal::Decimal,
	duration::Duration,
	identity::{IdentityId, IdentityKind},
	ordered_f32::OrderedF32,
	ordered_f64::OrderedF64,
	time::Time,
	uuid::{Uuid4, Uuid7},
	value_type::ValueType,
};

mod coerce;

#[derive(Debug, Clone, PartialEq)]
pub enum FromValueError {
	TypeMismatch {
		expected: ValueType,
		found: ValueType,
	},

	NoneValue {
		expected: ValueType,
	},

	OutOfRange {
		value: String,
		target_type: &'static str,
	},
}

impl Display for FromValueError {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			FromValueError::TypeMismatch {
				expected,
				found,
			} => {
				write!(f, "type mismatch: expected {:?}, found {:?}", expected, found)
			}
			FromValueError::NoneValue {
				expected,
			} => {
				write!(f, "type mismatch: expected {:?}, found none", expected)
			}
			FromValueError::OutOfRange {
				value,
				target_type,
			} => {
				write!(f, "value {} out of range for type {}", value, target_type)
			}
		}
	}
}

impl error::Error for FromValueError {}

pub trait TryFromValue: Sized {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError>;

	fn from_value(value: &Value) -> Option<Self> {
		match value {
			Value::None {
				..
			} => None,
			v => Self::try_from_value(v).ok(),
		}
	}
}

pub trait TryFromValueCoerce: Sized {
	fn try_from_value_coerce(value: &Value) -> Result<Self, FromValueError>;

	fn from_value_coerce(value: &Value) -> Option<Self> {
		match value {
			Value::None {
				..
			} => None,
			v => Self::try_from_value_coerce(v).ok(),
		}
	}
}

impl TryFromValue for Value {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		Ok(value.clone())
	}
}

impl TryFromValue for bool {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Bool(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Bool,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Bool,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for i8 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Int8(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Int8,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Int8,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for i16 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Int16(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Int16,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Int16,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for i32 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Int32(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Int32,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Int32,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for i64 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Int64(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Int64,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Int64,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for i128 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Int128(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Int128,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Int128,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for u8 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Uint8(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Uint8,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Uint8,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for u16 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Uint16(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Uint16,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Uint16,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for u32 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Uint32(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Uint32,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Uint32,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for u64 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Uint64(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Uint64,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Uint64,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for u128 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Uint128(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Uint128,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Uint128,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for f32 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Float32(v) => Ok(v.value()),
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

impl TryFromValue for f64 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Float64(v) => Ok(v.value()),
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

impl TryFromValue for String {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Utf8(v) => Ok(v.clone()),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Utf8,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Utf8,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for OrderedF32 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Float32(v) => Ok(*v),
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

impl TryFromValue for OrderedF64 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Float64(v) => Ok(*v),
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

impl TryFromValue for Blob {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Blob(v) => Ok(v.clone()),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Blob,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Blob,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for Uuid4 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Uuid4(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Uuid4,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Uuid4,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for Uuid7 {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Uuid7(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Uuid7,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Uuid7,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for Date {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Date(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Date,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Date,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for DateTime {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::DateTime(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::DateTime,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::DateTime,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for Time {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Time(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Time,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Time,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for Duration {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Duration(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Duration,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Duration,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for IdentityId {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::IdentityId(v) => Ok(*v),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::IdentityId,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::IdentityId,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for IdentityKind {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Uint8(byte) => Ok(IdentityKind::from_u8(*byte)),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::Uint8,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::Uint8,
				found: value.get_type(),
			}),
		}
	}
}

impl TryFromValue for Decimal {
	fn try_from_value(value: &Value) -> Result<Self, FromValueError> {
		match value {
			Value::Decimal(v) => Ok(v.clone()),
			_ if value.is_none() => Err(FromValueError::NoneValue {
				expected: ValueType::DECIMAL,
			}),
			_ => Err(FromValueError::TypeMismatch {
				expected: ValueType::DECIMAL,
				found: value.get_type(),
			}),
		}
	}
}

#[cfg(test)]
#[allow(clippy::approx_constant)]
pub mod tests;

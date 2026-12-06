// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{
	Value,
	blob::Blob,
	date::Date,
	datetime::DateTime,
	duration::Duration,
	identity::IdentityId,
	ordered_f32::OrderedF32,
	ordered_f64::OrderedF64,
	time::Time,
	uuid::{Uuid4, Uuid7},
	value_type::ValueType,
};

pub trait IntoValue {
	fn into_value(self) -> Value;
}

impl IntoValue for Value {
	fn into_value(self) -> Value {
		self
	}
}

impl IntoValue for bool {
	fn into_value(self) -> Value {
		Value::Bool(self)
	}
}

impl IntoValue for i8 {
	fn into_value(self) -> Value {
		Value::Int8(self)
	}
}

impl IntoValue for i16 {
	fn into_value(self) -> Value {
		Value::Int16(self)
	}
}

impl IntoValue for i32 {
	fn into_value(self) -> Value {
		Value::Int32(self)
	}
}

impl IntoValue for i64 {
	fn into_value(self) -> Value {
		Value::Int64(self)
	}
}

impl IntoValue for i128 {
	fn into_value(self) -> Value {
		Value::Int128(self)
	}
}

impl IntoValue for u8 {
	fn into_value(self) -> Value {
		Value::Uint8(self)
	}
}

impl IntoValue for u16 {
	fn into_value(self) -> Value {
		Value::Uint16(self)
	}
}

impl IntoValue for u32 {
	fn into_value(self) -> Value {
		Value::Uint32(self)
	}
}

impl IntoValue for u64 {
	fn into_value(self) -> Value {
		Value::Uint64(self)
	}
}

impl IntoValue for u128 {
	fn into_value(self) -> Value {
		Value::Uint128(self)
	}
}

impl IntoValue for f32 {
	fn into_value(self) -> Value {
		OrderedF32::try_from(self).map(Value::Float32).unwrap_or(Value::None {
			inner: ValueType::Float32,
		})
	}
}

impl IntoValue for f64 {
	fn into_value(self) -> Value {
		OrderedF64::try_from(self).map(Value::Float64).unwrap_or(Value::None {
			inner: ValueType::Float64,
		})
	}
}

impl IntoValue for String {
	fn into_value(self) -> Value {
		Value::Utf8(self)
	}
}

impl IntoValue for &str {
	fn into_value(self) -> Value {
		Value::Utf8(self.to_string())
	}
}

impl IntoValue for OrderedF32 {
	fn into_value(self) -> Value {
		Value::Float32(self)
	}
}

impl IntoValue for OrderedF64 {
	fn into_value(self) -> Value {
		Value::Float64(self)
	}
}

impl IntoValue for Blob {
	fn into_value(self) -> Value {
		Value::Blob(self)
	}
}

impl IntoValue for Uuid4 {
	fn into_value(self) -> Value {
		Value::Uuid4(self)
	}
}

impl IntoValue for Uuid7 {
	fn into_value(self) -> Value {
		Value::Uuid7(self)
	}
}

impl IntoValue for Date {
	fn into_value(self) -> Value {
		Value::Date(self)
	}
}

impl IntoValue for DateTime {
	fn into_value(self) -> Value {
		Value::DateTime(self)
	}
}

impl IntoValue for Time {
	fn into_value(self) -> Value {
		Value::Time(self)
	}
}

impl IntoValue for Duration {
	fn into_value(self) -> Value {
		Value::Duration(self)
	}
}

impl IntoValue for IdentityId {
	fn into_value(self) -> Value {
		Value::IdentityId(self)
	}
}

impl<T: IntoValue> IntoValue for Option<T> {
	fn into_value(self) -> Value {
		match self {
			Some(v) => v.into_value(),
			None => Value::none(),
		}
	}
}

impl IntoValue for Vec<u8> {
	fn into_value(self) -> Value {
		Value::Blob(Blob::new(self))
	}
}

impl IntoValue for &[u8] {
	fn into_value(self) -> Value {
		Value::Blob(Blob::from_slice(self))
	}
}

impl<const N: usize> IntoValue for [u8; N] {
	fn into_value(self) -> Value {
		Value::Blob(Blob::from_slice(&self))
	}
}

impl<const N: usize> IntoValue for &[u8; N] {
	fn into_value(self) -> Value {
		Value::Blob(Blob::from_slice(self))
	}
}

#[cfg(test)]
#[allow(clippy::approx_constant)]
pub mod tests;

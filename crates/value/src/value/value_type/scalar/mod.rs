// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt,
	fmt::{Display, Formatter},
};

use serde::{Deserialize, Serialize};

use crate::value::{
	constraint::{precision::Precision, scale::Scale},
	value_type::ValueType,
};

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ScalarType {
	Bool,
	Float32,
	Float64,
	Int8,
	Int16,
	Int32,
	Int64,
	Int128,
	Utf8,
	Uint8,
	Uint16,
	Uint32,
	Uint64,
	Uint128,
	Date,
	DateTime,
	Time,
	Duration,
	IdentityId,
	Uuid4,
	Uuid7,
	Blob,
	Decimal {
		precision: Precision,
		scale: Scale,
	},
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0} is not a scalar type")]
pub struct NotScalarType(pub ValueType);

impl ScalarType {
	pub const fn value_type(self) -> ValueType {
		match self {
			ScalarType::Bool => ValueType::Bool,
			ScalarType::Float32 => ValueType::Float32,
			ScalarType::Float64 => ValueType::Float64,
			ScalarType::Int8 => ValueType::Int8,
			ScalarType::Int16 => ValueType::Int16,
			ScalarType::Int32 => ValueType::Int32,
			ScalarType::Int64 => ValueType::Int64,
			ScalarType::Int128 => ValueType::Int128,
			ScalarType::Utf8 => ValueType::Utf8,
			ScalarType::Uint8 => ValueType::Uint8,
			ScalarType::Uint16 => ValueType::Uint16,
			ScalarType::Uint32 => ValueType::Uint32,
			ScalarType::Uint64 => ValueType::Uint64,
			ScalarType::Uint128 => ValueType::Uint128,
			ScalarType::Date => ValueType::Date,
			ScalarType::DateTime => ValueType::DateTime,
			ScalarType::Time => ValueType::Time,
			ScalarType::Duration => ValueType::Duration,
			ScalarType::IdentityId => ValueType::IdentityId,
			ScalarType::Uuid4 => ValueType::Uuid4,
			ScalarType::Uuid7 => ValueType::Uuid7,
			ScalarType::Blob => ValueType::Blob,
			ScalarType::Decimal {
				precision,
				scale,
			} => ValueType::Decimal {
				precision,
				scale,
			},
		}
	}
}

impl From<ScalarType> for ValueType {
	fn from(scalar: ScalarType) -> Self {
		scalar.value_type()
	}
}

impl TryFrom<&ValueType> for ScalarType {
	type Error = NotScalarType;

	fn try_from(ty: &ValueType) -> Result<Self, Self::Error> {
		Ok(match ty {
			ValueType::Bool => ScalarType::Bool,
			ValueType::Float32 => ScalarType::Float32,
			ValueType::Float64 => ScalarType::Float64,
			ValueType::Int8 => ScalarType::Int8,
			ValueType::Int16 => ScalarType::Int16,
			ValueType::Int32 => ScalarType::Int32,
			ValueType::Int64 => ScalarType::Int64,
			ValueType::Int128 => ScalarType::Int128,
			ValueType::Utf8 => ScalarType::Utf8,
			ValueType::Uint8 => ScalarType::Uint8,
			ValueType::Uint16 => ScalarType::Uint16,
			ValueType::Uint32 => ScalarType::Uint32,
			ValueType::Uint64 => ScalarType::Uint64,
			ValueType::Uint128 => ScalarType::Uint128,
			ValueType::Date => ScalarType::Date,
			ValueType::DateTime => ScalarType::DateTime,
			ValueType::Time => ScalarType::Time,
			ValueType::Duration => ScalarType::Duration,
			ValueType::IdentityId => ScalarType::IdentityId,
			ValueType::Uuid4 => ScalarType::Uuid4,
			ValueType::Uuid7 => ScalarType::Uuid7,
			ValueType::Blob => ScalarType::Blob,
			ValueType::Decimal {
				precision,
				scale,
			} => ScalarType::Decimal {
				precision: *precision,
				scale: *scale,
			},
			ValueType::Any
			| ValueType::DictionaryId(_)
			| ValueType::List(_)
			| ValueType::Record(_)
			| ValueType::Tuple(_)
			| ValueType::Digest {
				..
			}
			| ValueType::Enum(_) => return Err(NotScalarType(ty.clone())),
		})
	}
}

impl Display for ScalarType {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		Display::fmt(&self.value_type(), f)
	}
}

impl ValueType {
	pub fn is_key_type(&self) -> bool {
		!matches!(
			self,
			ValueType::Any
				| ValueType::List(_) | ValueType::Record(_)
				| ValueType::Tuple(_) | ValueType::Digest { .. }
		)
	}
}

#[cfg(test)]
mod tests;

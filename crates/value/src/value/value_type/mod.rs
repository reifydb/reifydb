// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

pub mod field;
pub mod get;
pub mod input_types;
pub mod interned;
pub mod name_length;
pub mod promote;
pub mod scalar;
pub mod size;
pub mod super_type;
pub mod type_spec;

mod display;
mod from_str;
mod from_value;

use crate::{
	encoding::LeBytes,
	value::{
		constraint::{precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		duration::Duration,
		identity::IdentityId,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::{
			interned::{Interned, RecordFields},
			scalar::ScalarType,
			type_spec::TypeSpec,
		},
	},
};

pub const TYPE_DEPTH_MAX: u16 = 128;

#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ValueType {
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

	Any,

	DictionaryId(ScalarType),

	List(Interned<TypeSpec>),

	Record(Interned<RecordFields>),

	Tuple(Interned<Vec<TypeSpec>>),

	Digest {
		inner: Option<ScalarType>,
		accuracy: u32,
	},

	Enum(Interned<String>),
}

impl ValueType {
	pub const DECIMAL: ValueType = ValueType::Decimal {
		precision: Precision::MAX,
		scale: Scale::new(10),
	};

	pub const fn decimal(precision: Precision, scale: Scale) -> Self {
		ValueType::Decimal {
			precision,
			scale,
		}
	}

	pub fn precision(&self) -> Option<Precision> {
		match self {
			ValueType::Decimal {
				precision,
				..
			} => Some(*precision),
			_ => None,
		}
	}

	pub fn scale(&self) -> Option<Scale> {
		match self {
			ValueType::Decimal {
				scale,
				..
			} => Some(*scale),
			_ => None,
		}
	}

	pub fn list_of(ty: ValueType) -> Self {
		ValueType::list(TypeSpec::bare(ty))
	}

	pub fn list(element: TypeSpec) -> Self {
		ValueType::List(Interned::of(element))
	}

	pub fn record(fields: RecordFields) -> Self {
		ValueType::Record(Interned::of(fields))
	}

	pub fn tuple(elements: Vec<TypeSpec>) -> Self {
		ValueType::Tuple(Interned::of(elements))
	}

	pub fn enum_named(name: impl Into<String>) -> Self {
		ValueType::Enum(Interned::of(name.into()))
	}

	pub const fn digest(inner: ScalarType, accuracy: u32) -> Self {
		ValueType::Digest {
			inner: Some(inner),
			accuracy,
		}
	}

	pub fn is_number(&self) -> bool {
		matches!(
			self,
			ValueType::Float32
				| ValueType::Float64 | ValueType::Int8
				| ValueType::Int16 | ValueType::Int32
				| ValueType::Int64 | ValueType::Int128
				| ValueType::Uint8 | ValueType::Uint16
				| ValueType::Uint32 | ValueType::Uint64
				| ValueType::Uint128 | ValueType::Decimal { .. }
		)
	}

	pub fn is_bool(&self) -> bool {
		matches!(self, ValueType::Bool)
	}

	pub fn is_signed_integer(&self) -> bool {
		matches!(
			self,
			ValueType::Int8 | ValueType::Int16 | ValueType::Int32 | ValueType::Int64 | ValueType::Int128
		)
	}

	pub fn is_unsigned_integer(&self) -> bool {
		matches!(
			self,
			ValueType::Uint8
				| ValueType::Uint16 | ValueType::Uint32
				| ValueType::Uint64 | ValueType::Uint128
		)
	}

	pub fn is_integer(&self) -> bool {
		self.is_signed_integer() || self.is_unsigned_integer()
	}

	pub fn is_floating_point(&self) -> bool {
		matches!(self, ValueType::Float32 | ValueType::Float64)
	}

	pub fn is_utf8(&self) -> bool {
		matches!(self, ValueType::Utf8)
	}

	pub fn is_temporal(&self) -> bool {
		matches!(self, ValueType::Date | ValueType::DateTime | ValueType::Time | ValueType::Duration)
	}

	pub fn is_uuid(&self) -> bool {
		matches!(self, ValueType::Uuid4 | ValueType::Uuid7)
	}

	pub fn is_blob(&self) -> bool {
		matches!(self, ValueType::Blob)
	}
}

impl ValueType {
	pub fn size(&self) -> usize {
		match self {
			ValueType::Bool => 1,
			ValueType::Float32 => 4,
			ValueType::Float64 => 8,
			ValueType::Int8 => 1,
			ValueType::Int16 => 2,
			ValueType::Int32 => 4,
			ValueType::Int64 => 8,
			ValueType::Int128 => 16,
			ValueType::Utf8 | ValueType::Enum(_) => 8,
			ValueType::Uint8 => 1,
			ValueType::Uint16 => 2,
			ValueType::Uint32 => 4,
			ValueType::Uint64 => 8,
			ValueType::Uint128 => 16,
			ValueType::Date => Date::ENCODED_SIZE,
			ValueType::DateTime => DateTime::ENCODED_SIZE,
			ValueType::Time => Time::ENCODED_SIZE,
			ValueType::Duration => Duration::ENCODED_SIZE,
			ValueType::IdentityId => IdentityId::ENCODED_SIZE,
			ValueType::Uuid4 => Uuid4::ENCODED_SIZE,
			ValueType::Uuid7 => Uuid7::ENCODED_SIZE,
			ValueType::Blob => 8,
			ValueType::Decimal {
				precision,
				..
			} => {
				if precision.value() <= 38 {
					16
				} else {
					32
				}
			}
			ValueType::Any => 8,
			ValueType::List(_) => 8,
			ValueType::Record(_) => 8,
			ValueType::Tuple(_) => 8,
			ValueType::DictionaryId(_) => 16,
			ValueType::Digest {
				..
			} => 8,
		}
	}

	pub fn alignment(&self) -> usize {
		match self {
			ValueType::Bool => 1,
			ValueType::Float32 => 4,
			ValueType::Float64 => 8,
			ValueType::Int8 => 1,
			ValueType::Int16 => 2,
			ValueType::Int32 => 4,
			ValueType::Int64 => 8,
			ValueType::Int128 => 16,
			ValueType::Utf8 | ValueType::Enum(_) => 4,
			ValueType::Uint8 => 1,
			ValueType::Uint16 => 2,
			ValueType::Uint32 => 4,
			ValueType::Uint64 => 8,
			ValueType::Uint128 => 16,
			ValueType::Date => 4,
			ValueType::DateTime => DateTime::ALIGNMENT,
			ValueType::Time => 8,
			ValueType::Duration => 8,
			ValueType::IdentityId => 8,
			ValueType::Uuid4 => 8,
			ValueType::Uuid7 => 8,
			ValueType::Blob => 4,
			ValueType::Decimal {
				..
			} => 16,
			ValueType::Any => 8,
			ValueType::DictionaryId(_) => 16,
			ValueType::List(_) => 8,
			ValueType::Record(_) => 8,
			ValueType::Tuple(_) => 8,
			ValueType::Digest {
				..
			} => 4,
		}
	}
}

#[cfg(test)]
mod tests;

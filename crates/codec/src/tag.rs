// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::{
	error::{DecodeError, EncodeError},
	option_depth::OptionDepth,
};

pub const RESERVED_KIND: u8 = 63;
pub const EXTENDED_TYPE_TAG: u8 = 0xFF;

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ValueKind {
	None = 0,
	Bool = 1,
	Float32 = 2,
	Float64 = 3,
	Int8 = 4,
	Int16 = 5,
	Int32 = 6,
	Int64 = 7,
	Int128 = 8,
	Utf8 = 9,
	Uint8 = 10,
	Uint16 = 11,
	Uint32 = 12,
	Uint64 = 13,
	Uint128 = 14,
	Date = 15,
	DateTime = 16,
	Time = 17,
	Duration = 18,
	IdentityId = 19,
	Uuid4 = 20,
	Uuid7 = 21,
	Blob = 22,
	Decimal = 23,
	Any = 24,
	DictionaryId = 25,
	Type = 26,
	List = 27,
	Record = 28,
	Tuple = 29,
	Digest = 30,
	Enum = 31,
}

impl ValueKind {
	pub const ALL: [ValueKind; 32] = [
		ValueKind::None,
		ValueKind::Bool,
		ValueKind::Float32,
		ValueKind::Float64,
		ValueKind::Int8,
		ValueKind::Int16,
		ValueKind::Int32,
		ValueKind::Int64,
		ValueKind::Int128,
		ValueKind::Utf8,
		ValueKind::Uint8,
		ValueKind::Uint16,
		ValueKind::Uint32,
		ValueKind::Uint64,
		ValueKind::Uint128,
		ValueKind::Date,
		ValueKind::DateTime,
		ValueKind::Time,
		ValueKind::Duration,
		ValueKind::IdentityId,
		ValueKind::Uuid4,
		ValueKind::Uuid7,
		ValueKind::Blob,
		ValueKind::Decimal,
		ValueKind::Any,
		ValueKind::DictionaryId,
		ValueKind::Type,
		ValueKind::List,
		ValueKind::Record,
		ValueKind::Tuple,
		ValueKind::Digest,
		ValueKind::Enum,
	];

	pub const fn byte(self) -> u8 {
		self as u8
	}

	pub fn from_byte(byte: u8) -> Option<ValueKind> {
		if byte < Self::ALL.len() as u8 {
			Some(Self::ALL[byte as usize])
		} else {
			None
		}
	}

	pub fn of_value(value: &Value) -> ValueKind {
		match value {
			Value::None {
				..
			} => ValueKind::None,
			Value::Bool(_) => ValueKind::Bool,
			Value::Float32(_) => ValueKind::Float32,
			Value::Float64(_) => ValueKind::Float64,
			Value::Int8(_) => ValueKind::Int8,
			Value::Int16(_) => ValueKind::Int16,
			Value::Int32(_) => ValueKind::Int32,
			Value::Int64(_) => ValueKind::Int64,
			Value::Int128(_) => ValueKind::Int128,
			Value::Utf8(_) => ValueKind::Utf8,
			Value::Enum(_) => ValueKind::Enum,
			Value::Uint8(_) => ValueKind::Uint8,
			Value::Uint16(_) => ValueKind::Uint16,
			Value::Uint32(_) => ValueKind::Uint32,
			Value::Uint64(_) => ValueKind::Uint64,
			Value::Uint128(_) => ValueKind::Uint128,
			Value::Date(_) => ValueKind::Date,
			Value::DateTime(_) => ValueKind::DateTime,
			Value::Time(_) => ValueKind::Time,
			Value::Duration(_) => ValueKind::Duration,
			Value::IdentityId(_) => ValueKind::IdentityId,
			Value::Uuid4(_) => ValueKind::Uuid4,
			Value::Uuid7(_) => ValueKind::Uuid7,
			Value::Blob(_) => ValueKind::Blob,
			Value::Decimal(_) => ValueKind::Decimal,
			Value::Any(_) => ValueKind::Any,
			Value::DictionaryId(_) => ValueKind::DictionaryId,
			Value::Type(_) => ValueKind::Type,
			Value::List(_) => ValueKind::List,
			Value::Record(_) => ValueKind::Record,
			Value::Tuple(_) => ValueKind::Tuple,
			Value::Digest(_) => ValueKind::Digest,
		}
	}

	pub fn of_type(ty: &ValueType) -> ValueKind {
		match ty {
			ValueType::Option(inner) => Self::of_type(inner),
			ValueType::Bool => ValueKind::Bool,
			ValueType::Float32 => ValueKind::Float32,
			ValueType::Float64 => ValueKind::Float64,
			ValueType::Int8 => ValueKind::Int8,
			ValueType::Int16 => ValueKind::Int16,
			ValueType::Int32 => ValueKind::Int32,
			ValueType::Int64 => ValueKind::Int64,
			ValueType::Int128 => ValueKind::Int128,
			ValueType::Utf8 => ValueKind::Utf8,
			ValueType::Enum(_) => ValueKind::Enum,
			ValueType::Uint8 => ValueKind::Uint8,
			ValueType::Uint16 => ValueKind::Uint16,
			ValueType::Uint32 => ValueKind::Uint32,
			ValueType::Uint64 => ValueKind::Uint64,
			ValueType::Uint128 => ValueKind::Uint128,
			ValueType::Date => ValueKind::Date,
			ValueType::DateTime => ValueKind::DateTime,
			ValueType::Time => ValueKind::Time,
			ValueType::Duration => ValueKind::Duration,
			ValueType::IdentityId => ValueKind::IdentityId,
			ValueType::Uuid4 => ValueKind::Uuid4,
			ValueType::Uuid7 => ValueKind::Uuid7,
			ValueType::Blob => ValueKind::Blob,
			ValueType::Decimal {
				..
			} => ValueKind::Decimal,
			ValueType::Any => ValueKind::Any,
			ValueType::DictionaryId => ValueKind::DictionaryId,
			ValueType::List(_) => ValueKind::List,
			ValueType::Record(_) => ValueKind::Record,
			ValueType::Tuple(_) => ValueKind::Tuple,
			ValueType::Digest {
				..
			} => ValueKind::Digest,
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TypeTag(u8);

impl TypeTag {
	pub fn new(kind: ValueKind, depth: u8) -> Result<TypeTag, EncodeError> {
		if depth > OptionDepth::MAX.depth() {
			return Err(EncodeError::OptionDepthTooDeep {
				depth: depth as u32,
				max: OptionDepth::MAX.depth(),
			});
		}
		Ok(TypeTag((depth << 6) | kind.byte()))
	}

	pub const fn byte(self) -> u8 {
		self.0
	}

	pub const fn depth(self) -> u8 {
		self.0 >> 6
	}

	pub const fn kind_bits(self) -> u8 {
		self.0 & 0x3F
	}

	pub fn kind(self) -> Option<ValueKind> {
		ValueKind::from_byte(self.kind_bits())
	}

	pub fn from_byte(byte: u8) -> Result<TypeTag, DecodeError> {
		let kind_bits = byte & 0x3F;
		if kind_bits == RESERVED_KIND {
			return Err(DecodeError::ReservedTag(byte));
		}
		if ValueKind::from_byte(kind_bits).is_none() {
			return Err(DecodeError::UnknownTypeCode(byte));
		}
		let tag = TypeTag(byte);
		if tag.depth() > 0 && kind_bits == ValueKind::None.byte() {
			return Err(DecodeError::InvalidData(format!(
				"tag byte 0x{byte:02X} wraps the none kind in option depth {}",
				tag.depth()
			)));
		}
		Ok(tag)
	}

	pub fn of_type(ty: &ValueType) -> Result<TypeTag, EncodeError> {
		let (base, depth) = peel_options(ty);
		if depth > OptionDepth::MAX.depth() as u32 {
			return Err(EncodeError::OptionDepthTooDeep {
				depth,
				max: OptionDepth::MAX.depth(),
			});
		}
		Self::new(ValueKind::of_type(base), depth as u8)
	}

	pub fn to_type(self) -> Result<ValueType, DecodeError> {
		let base = match self.kind().ok_or(DecodeError::UnknownTypeCode(self.0))? {
			ValueKind::None | ValueKind::Type => {
				return Err(DecodeError::UnsupportedType(format!(
					"kind {:?} has no standalone value type",
					self.kind()
				)));
			}
			ValueKind::Enum => {
				return Err(DecodeError::UnsupportedType(
					"kind Enum needs its sumtype, which a type tag does not carry".to_string(),
				));
			}
			ValueKind::Digest => {
				return Err(DecodeError::UnsupportedType(
					"kind Digest needs its inner type and accuracy, which a type tag does not carry"
						.to_string(),
				));
			}
			ValueKind::Bool => ValueType::Bool,
			ValueKind::Float32 => ValueType::Float32,
			ValueKind::Float64 => ValueType::Float64,
			ValueKind::Int8 => ValueType::Int8,
			ValueKind::Int16 => ValueType::Int16,
			ValueKind::Int32 => ValueType::Int32,
			ValueKind::Int64 => ValueType::Int64,
			ValueKind::Int128 => ValueType::Int128,
			ValueKind::Utf8 => ValueType::Utf8,
			ValueKind::Uint8 => ValueType::Uint8,
			ValueKind::Uint16 => ValueType::Uint16,
			ValueKind::Uint32 => ValueType::Uint32,
			ValueKind::Uint64 => ValueType::Uint64,
			ValueKind::Uint128 => ValueType::Uint128,
			ValueKind::Date => ValueType::Date,
			ValueKind::DateTime => ValueType::DateTime,
			ValueKind::Time => ValueType::Time,
			ValueKind::Duration => ValueType::Duration,
			ValueKind::IdentityId => ValueType::IdentityId,
			ValueKind::Uuid4 => ValueType::Uuid4,
			ValueKind::Uuid7 => ValueType::Uuid7,
			ValueKind::Blob => ValueType::Blob,
			ValueKind::Decimal => ValueType::DECIMAL,
			ValueKind::Any => ValueType::Any,
			ValueKind::DictionaryId => ValueType::DictionaryId,
			ValueKind::List => ValueType::List(Box::new(ValueType::Any)),
			ValueKind::Record => ValueType::Record(Vec::new()),
			ValueKind::Tuple => ValueType::Tuple(Vec::new()),
		};
		Ok((0..self.depth()).fold(base, |ty, _| ValueType::Option(Box::new(ty))))
	}
}

pub(crate) fn peel_options(ty: &ValueType) -> (&ValueType, u32) {
	let mut depth = 0u32;
	let mut base = ty;
	while let ValueType::Option(inner) = base {
		depth += 1;
		base = inner;
	}
	(base, depth)
}

pub fn value_type_from_tag_byte(byte: u8) -> ValueType {
	TypeTag::from_byte(byte).and_then(TypeTag::to_type).expect("invalid persisted type tag byte")
}

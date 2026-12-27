// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{TypeError, ValueError},
	value::value_type::{ValueType, name_length::TypeNameLength, size::TypeSize},
};
use thiserror::Error;

#[derive(Debug, Error, PartialEq)]
pub enum EncodeError {
	#[error("unsupported type: {0}")]
	UnsupportedType(String),

	#[error("column {column} is not optional and cannot hold none")]
	NoneInBareColumn {
		column: String,
	},

	#[error("serialization failed: {0}")]
	Serialization(String),

	#[error("compression failed: {0}")]
	Compression(String),

	#[error(transparent)]
	Value(#[from] ValueError),

	#[error("maximum nesting depth exceeded")]
	MaxDepthExceeded,
}

#[derive(Debug, Error, PartialEq)]
pub enum DecodeError {
	#[error("unexpected EOF: expected {expected} bytes, got {available}")]
	UnexpectedEof {
		expected: usize,
		available: usize,
	},

	#[error("invalid magic: 0x{0:08X}")]
	InvalidMagic(u32),

	#[error("unsupported version: {0}")]
	UnsupportedVersion(u16),

	#[error("unknown type code: {0}")]
	UnknownTypeCode(u8),

	#[error("unknown encoding: {0}")]
	UnknownEncoding(u8),

	#[error("reserved tag byte: 0x{0:02X}")]
	ReservedTag(u8),

	#[error("trailing bytes: {0} remaining after decode")]
	TrailingBytes(usize),

	#[error("invalid data: {0}")]
	InvalidData(String),

	#[error("unsupported type: {0}")]
	UnsupportedType(String),

	#[error("column '{column_name}' decode failed{}: {source}", row_index.map(|r| format!(" at row {}", r)).unwrap_or_default())]
	ColumnDecodeFailed {
		column_name: String,
		row_index: Option<usize>,
		source: Box<DecodeError>,
	},

	#[error("deserialization failed: {0}")]
	Deserialization(String),

	#[error("decompression failed: {0}")]
	Decompression(String),

	#[error("maximum nesting depth exceeded at byte {offset}")]
	MaxDepthExceeded {
		offset: usize,
	},

	#[error("the name inside a type is longer than {} bytes", max.bytes())]
	TypeNameTooLong {
		max: TypeNameLength,
	},

	#[error("a type is larger than {} bytes", max.bytes())]
	TypeTooLarge {
		max: TypeSize,
	},

	#[error("a list, record or tuple holds a value that does not fit its declared type")]
	ValueDoesNotFitType,
}

impl From<EncodeError> for ValueError {
	fn from(err: EncodeError) -> Self {
		match err {
			EncodeError::Value(error) => error,
			EncodeError::MaxDepthExceeded => TypeError::MaxDepthExceeded.into(),
			other => TypeError::SerdeSerialize {
				message: other.to_string(),
			}
			.into(),
		}
	}
}

#[derive(Debug, Error, PartialEq)]
#[error("field {index} is stored as {stored}, read as {expected}")]
pub struct FieldTypeMismatch {
	pub index: usize,
	pub stored: ValueType,
	pub expected: ValueType,
}

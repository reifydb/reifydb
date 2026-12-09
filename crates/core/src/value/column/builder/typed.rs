// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, builder::ArrayBuilder};
use reifydb_value::value::{
	constraint::bytes::FieldBytes,
	value_type::{ValueType, field::FieldType},
};

use crate::value::column::builder::TypedBuilder;
impl TypedBuilder {
	pub(crate) fn append_null(&mut self) {
		match self {
			TypedBuilder::Bool(b) => b.append_null(),
			TypedBuilder::Int8(b) => b.append_null(),
			TypedBuilder::Int16(b) => b.append_null(),
			TypedBuilder::Int32(b) => b.append_null(),
			TypedBuilder::Int64(b) => b.append_null(),
			TypedBuilder::Int128(b) => b.append_null(),
			TypedBuilder::Uint8(b) => b.append_null(),
			TypedBuilder::Uint16(b) => b.append_null(),
			TypedBuilder::Uint32(b) => b.append_null(),
			TypedBuilder::Uint64(b) => b.append_null(),
			TypedBuilder::Uint128(b) => b.append_null(),
			TypedBuilder::Float32(b) => b.append_null(),
			TypedBuilder::Float64(b) => b.append_null(),
			TypedBuilder::Date(b) => b.append_null(),
			TypedBuilder::DateTime(b) => b.append_null(),
			TypedBuilder::Time(b) => b.append_null(),
			TypedBuilder::Duration(b) => b.append_null(),
			TypedBuilder::IdentityId(b) => b.append_null(),
			TypedBuilder::Uuid4(b) => b.append_null(),
			TypedBuilder::Uuid7(b) => b.append_null(),
			TypedBuilder::DictionaryId {
				builder,
				..
			} => builder.append_null(),
			TypedBuilder::Utf8 {
				builder,
				..
			} => builder.append_null(),
			TypedBuilder::Blob {
				builder,
				..
			}
			| TypedBuilder::Any {
				builder,
				..
			}
			| TypedBuilder::Digest {
				builder,
				..
			} => builder.append_null(),
			TypedBuilder::Decimal(b) => b.append_null(),
		}
	}

	pub fn len(&self) -> usize {
		match self {
			TypedBuilder::Bool(b) => b.len(),
			TypedBuilder::Int8(b) => b.len(),
			TypedBuilder::Int16(b) => b.len(),
			TypedBuilder::Int32(b) => b.len(),
			TypedBuilder::Int64(b) => b.len(),
			TypedBuilder::Int128(b) => b.len(),
			TypedBuilder::Uint8(b) => b.len(),
			TypedBuilder::Uint16(b) => b.len(),
			TypedBuilder::Uint32(b) => b.len(),
			TypedBuilder::Uint64(b) => b.len(),
			TypedBuilder::Uint128(b) => b.len(),
			TypedBuilder::Float32(b) => b.len(),
			TypedBuilder::Float64(b) => b.len(),
			TypedBuilder::Date(b) => b.len(),
			TypedBuilder::DateTime(b) => b.len(),
			TypedBuilder::Time(b) => b.len(),
			TypedBuilder::Duration(b) => b.len(),
			TypedBuilder::IdentityId(b) => b.len(),
			TypedBuilder::Uuid4(b) => b.len(),
			TypedBuilder::Uuid7(b) => b.len(),
			TypedBuilder::DictionaryId {
				builder,
				..
			} => builder.len(),
			TypedBuilder::Utf8 {
				builder,
				..
			} => builder.len(),
			TypedBuilder::Blob {
				builder,
				..
			}
			| TypedBuilder::Any {
				builder,
				..
			}
			| TypedBuilder::Digest {
				builder,
				..
			} => builder.len(),
			TypedBuilder::Decimal(b) => b.len(),
		}
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}

	pub fn get_type(&self) -> ValueType {
		match self {
			TypedBuilder::Bool(_) => ValueType::Bool,
			TypedBuilder::Int8(_) => ValueType::Int8,
			TypedBuilder::Int16(_) => ValueType::Int16,
			TypedBuilder::Int32(_) => ValueType::Int32,
			TypedBuilder::Int64(_) => ValueType::Int64,
			TypedBuilder::Int128(_) => ValueType::Int128,
			TypedBuilder::Uint8(_) => ValueType::Uint8,
			TypedBuilder::Uint16(_) => ValueType::Uint16,
			TypedBuilder::Uint32(_) => ValueType::Uint32,
			TypedBuilder::Uint64(_) => ValueType::Uint64,
			TypedBuilder::Uint128(_) => ValueType::Uint128,
			TypedBuilder::Float32(_) => ValueType::Float32,
			TypedBuilder::Float64(_) => ValueType::Float64,
			TypedBuilder::Date(_) => ValueType::Date,
			TypedBuilder::DateTime(_) => ValueType::DateTime,
			TypedBuilder::Time(_) => ValueType::Time,
			TypedBuilder::Duration(_) => ValueType::Duration,
			TypedBuilder::IdentityId(_) => ValueType::IdentityId,
			TypedBuilder::Uuid4(_) => ValueType::Uuid4,
			TypedBuilder::Uuid7(_) => ValueType::Uuid7,
			TypedBuilder::DictionaryId {
				..
			} => ValueType::DictionaryId,
			TypedBuilder::Utf8 {
				..
			} => ValueType::Utf8,
			TypedBuilder::Blob {
				..
			} => ValueType::Blob,
			TypedBuilder::Decimal(b) => ValueType::decimal(b.precision(), b.scale()),
			TypedBuilder::Any {
				declared_type,
				..
			} => declared_type.clone().unwrap_or(ValueType::Any),
			TypedBuilder::Digest {
				inner,
				accuracy,
				..
			} => ValueType::Digest {
				inner: Box::new(inner.clone()),
				accuracy: *accuracy,
			},
		}
	}

	pub(crate) fn finish(self) -> (FieldType, ArrayRef) {
		let value_type = self.get_type();
		let bare = |array: ArrayRef| {
			(
				FieldType {
					value_type: Some(value_type.clone()),
					..FieldType::default()
				},
				array,
			)
		};
		match self {
			TypedBuilder::Bool(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Int8(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Int16(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Int32(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Int64(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Int128(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Uint8(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Uint16(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Uint32(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Uint64(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Uint128(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Float32(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Float64(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Date(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::DateTime(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Time(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Duration(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::IdentityId(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Uuid4(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::Uuid7(mut b) => bare(Arc::new(b.finish())),
			TypedBuilder::DictionaryId {
				mut builder,
				dictionary_id,
			} => (
				FieldType {
					value_type: Some(value_type),
					dictionary_id,
					..FieldType::default()
				},
				Arc::new(builder.finish()),
			),
			TypedBuilder::Utf8 {
				mut builder,
				bytes_max,
			} => (
				FieldType {
					value_type: Some(value_type),
					bytes_max: limit(bytes_max),
					..FieldType::default()
				},
				Arc::new(builder.finish()),
			),
			TypedBuilder::Blob {
				mut builder,
				bytes_max,
			} => (
				FieldType {
					value_type: Some(value_type),
					bytes_max: limit(bytes_max),
					..FieldType::default()
				},
				Arc::new(builder.finish()),
			),
			TypedBuilder::Decimal(mut b) => bare(b.finish().into_array()),
			TypedBuilder::Any {
				mut builder,
				declared_type,
			} => (
				FieldType {
					value_type: Some(value_type),
					declared_type,
					..FieldType::default()
				},
				Arc::new(builder.finish()),
			),
			TypedBuilder::Digest {
				mut builder,
				..
			} => bare(Arc::new(builder.finish())),
		}
	}
}

fn limit(bytes_max: FieldBytes) -> Option<FieldBytes> {
	(bytes_max != FieldBytes::MAX).then_some(bytes_max)
}

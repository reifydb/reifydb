// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use arrow_array::{
	Array, ArrayRef,
	builder::{
		BooleanBuilder, FixedSizeBinaryBuilder, LargeBinaryBuilder, LargeStringBuilder,
		PrimitiveBuilder,
	},
	types::TimestampNanosecondType,
};
use arrow_schema::FieldRef;
use reifydb_value::value::{
	constraint::bytes::FieldBytes,
	container::{dictionary_array::DICTIONARY_ENTRY_WIDTH, temporal_array::datetime_timezone, uuid_array::UUID_WIDTH},
	dictionary::DictionaryId,
	value_type::{ValueType, field::named},
};

use crate::value::column::{
	builder::{ColumnBuilder, TypedBuilder, decimal::DecimalBuilder, wide::WideBuilder},
	push::Push,
};
impl ColumnBuilder {
	pub fn with_capacity(target: ValueType, capacity: usize) -> Self {
		let inner = match target {
			ValueType::Enum(_) => unreachable!("enum columns are only made at the result edge"),
			ValueType::Option(inner) => {
				return ColumnBuilder {
					optional: true,
					..ColumnBuilder::with_capacity(*inner, capacity)
				};
			}
			ValueType::Bool => TypedBuilder::Bool(BooleanBuilder::with_capacity(capacity)),
			ValueType::Int8 => TypedBuilder::Int8(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Int16 => TypedBuilder::Int16(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Int32 => TypedBuilder::Int32(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Int64 => TypedBuilder::Int64(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Int128 => TypedBuilder::Int128(WideBuilder::with_capacity(capacity)),
			ValueType::Uint8 => TypedBuilder::Uint8(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Uint16 => TypedBuilder::Uint16(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Uint32 => TypedBuilder::Uint32(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Uint64 => TypedBuilder::Uint64(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Uint128 => TypedBuilder::Uint128(WideBuilder::with_capacity(capacity)),
			ValueType::Float32 => TypedBuilder::Float32(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Float64 => TypedBuilder::Float64(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Date => TypedBuilder::Date(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::DateTime => TypedBuilder::DateTime(
				PrimitiveBuilder::<TimestampNanosecondType>::with_capacity(capacity)
					.with_timezone(datetime_timezone()),
			),
			ValueType::Time => TypedBuilder::Time(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Duration => TypedBuilder::Duration(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::IdentityId => TypedBuilder::IdentityId(FixedSizeBinaryBuilder::with_capacity(
				capacity,
				UUID_WIDTH as i32,
			)),
			ValueType::Uuid4 => {
				TypedBuilder::Uuid4(FixedSizeBinaryBuilder::with_capacity(capacity, UUID_WIDTH as i32))
			}
			ValueType::Uuid7 => {
				TypedBuilder::Uuid7(FixedSizeBinaryBuilder::with_capacity(capacity, UUID_WIDTH as i32))
			}
			ValueType::DictionaryId => TypedBuilder::DictionaryId {
				builder: FixedSizeBinaryBuilder::with_capacity(capacity, DICTIONARY_ENTRY_WIDTH as i32),
				dictionary_id: None,
			},
			ValueType::Utf8 => TypedBuilder::Utf8 {
				builder: LargeStringBuilder::with_capacity(capacity, capacity * 16),
				bytes_max: FieldBytes::MAX,
			},
			ValueType::Blob => TypedBuilder::Blob {
				builder: LargeBinaryBuilder::with_capacity(capacity, capacity * 32),
				bytes_max: FieldBytes::MAX,
			},
			ValueType::Decimal {
				precision,
				scale,
			} => TypedBuilder::Decimal(DecimalBuilder::with_capacity(precision, scale, capacity)),
			ValueType::Any | ValueType::Tuple(_) => TypedBuilder::Any {
				builder: LargeBinaryBuilder::with_capacity(capacity, 0),
				declared_type: None,
			},
			declared @ (ValueType::List(_) | ValueType::Record(_)) => TypedBuilder::Any {
				builder: LargeBinaryBuilder::with_capacity(capacity, 0),
				declared_type: Some(declared),
			},
			ValueType::Digest {
				inner,
				accuracy,
			} => TypedBuilder::Digest {
				builder: LargeBinaryBuilder::with_capacity(capacity, 0),
				inner: *inner,
				accuracy,
			},
		};
		ColumnBuilder {
			inner,
			optional: false,
		}
	}

	pub fn inner(&self) -> &TypedBuilder {
		&self.inner
	}

	pub fn push<T>(&mut self, value: T)
	where
		ColumnBuilder: Push<T>,
		T: Debug,
	{
		<Self as Push<T>>::push(self, value)
	}

	pub fn set_dictionary_id(&mut self, id: DictionaryId) {
		if let TypedBuilder::DictionaryId {
			dictionary_id,
			..
		} = &mut self.inner
		{
			*dictionary_id = Some(id);
		}
	}

	pub fn dictionary_id(&self) -> Option<DictionaryId> {
		match &self.inner {
			TypedBuilder::DictionaryId {
				dictionary_id,
				..
			} => *dictionary_id,
			_ => None,
		}
	}

	pub fn len(&self) -> usize {
		self.inner.len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}

	pub fn get_type(&self) -> ValueType {
		match self.optional {
			true => ValueType::Option(Box::new(self.inner.get_type())),
			false => self.inner.get_type(),
		}
	}

	pub fn finish(self, name: &str) -> (FieldRef, ArrayRef) {
		let (mut field_type, array) = self.inner.finish();
		if let Some(value_type) = field_type.value_type.take() {
			field_type.value_type = Some(match self.optional || array.null_count() > 0 {
				true => ValueType::Option(Box::new(value_type)),
				false => value_type,
			});
		}
		named(name, field_type, array)
	}
}

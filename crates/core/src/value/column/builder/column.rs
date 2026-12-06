// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use arrow_array::{
	Array, ArrayRef,
	builder::{
		ArrayBuilder, BooleanBuilder, FixedSizeBinaryBuilder, LargeBinaryBuilder, LargeStringBuilder,
		NullBuilder, PrimitiveBuilder,
	},
	types::TimestampNanosecondType,
};
use arrow_buffer::bit_util;
use arrow_schema::FieldRef;
use reifydb_value::{
	error::ValueError,
	value::{
		column_view::{ColumnView, ViewData},
		constraint::bytes::FieldBytes,
		container::{
			dictionary_array::DICTIONARY_ENTRY_WIDTH, temporal_array::datetime_timezone,
			uuid_array::UUID_WIDTH,
		},
		dictionary::DictionaryId,
		value_type::{ValueType, field::named},
	},
};

use crate::{
	internal_err,
	value::column::{
		builder::{
			ColumnBuilder, TypedBuilder,
			array::{append_fixed_array, append_varlen},
			decimal::DecimalBuilder,
			wide::WideBuilder,
		},
		push::Push,
	},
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
			ValueType::Int1 => TypedBuilder::Int1(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Int16 => TypedBuilder::Int16(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Int32 => TypedBuilder::Int32(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Int64 => TypedBuilder::Int64(PrimitiveBuilder::with_capacity(capacity)),
			ValueType::Int128 => TypedBuilder::Int128(WideBuilder::with_capacity(capacity)),
			ValueType::Uint1 => TypedBuilder::Uint1(PrimitiveBuilder::with_capacity(capacity)),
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

	pub fn like(view: &ColumnView, capacity: usize) -> Self {
		if view.is_none() {
			return ColumnBuilder::untyped_none();
		}
		let mut builder = ColumnBuilder::with_capacity(view.get_type(), capacity);
		builder.copy_details(&view.data);
		builder
	}

	pub fn from_view(view: &ColumnView) -> Self {
		ColumnBuilder {
			inner: TypedBuilder::from_view(&view.data),
			optional: view.is_nullable() || view.none_count() > 0,
		}
	}

	pub(crate) fn untyped_none() -> Self {
		ColumnBuilder {
			inner: TypedBuilder::None(NullBuilder::new()),
			optional: true,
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

	pub fn extend(&mut self, other: &ColumnView) -> Result<(), ValueError> {
		match (self.is_untyped_none(), other.is_untyped_none()) {
			(true, true) => {
				let len = self.len() + other.len();
				*self = ColumnBuilder::untyped_none();
				self.append_nones(len);
				return Ok(());
			}
			(true, false) => {
				let len = self.len();
				*self = ColumnBuilder::like(other, len + other.len());
				self.append_nones(len);
				self.optional = true;
			}
			(false, true) => {
				self.append_nones(other.len());
				return Ok(());
			}
			(false, false) => {}
		}
		let other_optional = other.is_nullable() || other.none_count() > 0;
		if self.optional && other_optional && !self.same_type(other) {
			return internal_err!("column type mismatch in Option extend");
		}
		self.append_view(other)?;
		self.optional |= other_optional;
		Ok(())
	}

	pub fn append_values(&mut self, other: &ColumnView) -> Result<(), ValueError> {
		let nones = other.none_count();
		if nones == other.len() {
			self.append_nones(other.len());
			return Ok(());
		}
		self.append_view(other)?;
		self.optional |= nones > 0;
		Ok(())
	}

	fn append_nones(&mut self, count: usize) {
		for _ in 0..count {
			self.push_none();
		}
	}

	fn same_type(&self, other: &ColumnView) -> bool {
		let same_family =
			matches!((&self.inner, &other.data), (TypedBuilder::Decimal(_), ViewData::Decimal(_)));
		same_family || self.inner.get_type() == other.base_type()
	}

	fn is_untyped_none(&self) -> bool {
		match &self.inner {
			TypedBuilder::None(_) => true,
			TypedBuilder::Any {
				builder,
				declared_type: None,
			} if self.optional => match builder.validity_slice() {
				Some(bits) => (0..builder.len()).all(|index| !bit_util::get_bit(bits, index)),
				None => builder.is_empty(),
			},
			_ => false,
		}
	}

	fn copy_details(&mut self, data: &ViewData) {
		match (data, &mut self.inner) {
			(
				ViewData::Utf8 {
					bytes_max: source,
					..
				},
				TypedBuilder::Utf8 {
					bytes_max: target,
					..
				},
			)
			| (
				ViewData::Blob {
					bytes_max: source,
					..
				},
				TypedBuilder::Blob {
					bytes_max: target,
					..
				},
			) => *target = *source,
			(
				ViewData::DictionaryId {
					dictionary_id: Some(source),
					..
				},
				TypedBuilder::DictionaryId {
					dictionary_id: target,
					..
				},
			) => *target = Some(*source),
			_ => {}
		}
	}

	fn append_view(&mut self, other: &ColumnView) -> Result<(), ValueError> {
		match (&mut self.inner, &other.data) {
			(TypedBuilder::Bool(l), ViewData::Bool(r)) => l.append_array(r),
			(TypedBuilder::Int1(l), ViewData::Int1(r)) => l.append_array(r),
			(TypedBuilder::Int16(l), ViewData::Int16(r)) => l.append_array(r),
			(TypedBuilder::Int32(l), ViewData::Int32(r)) => l.append_array(r),
			(TypedBuilder::Int64(l), ViewData::Int64(r)) => l.append_array(r),
			(TypedBuilder::Int128(l), ViewData::Int128(r)) => l.append_array(r)?,
			(TypedBuilder::Uint1(l), ViewData::Uint1(r)) => l.append_array(r),
			(TypedBuilder::Uint16(l), ViewData::Uint16(r)) => l.append_array(r),
			(TypedBuilder::Uint32(l), ViewData::Uint32(r)) => l.append_array(r),
			(TypedBuilder::Uint64(l), ViewData::Uint64(r)) => l.append_array(r),
			(TypedBuilder::Uint128(l), ViewData::Uint128(r)) => l.append_array(r)?,
			(TypedBuilder::Float32(l), ViewData::Float32(r)) => l.append_array(r),
			(TypedBuilder::Float64(l), ViewData::Float64(r)) => l.append_array(r),
			(TypedBuilder::Date(l), ViewData::Date(r)) => l.append_array(r),
			(TypedBuilder::DateTime(l), ViewData::DateTime(r)) => l.append_array(r),
			(TypedBuilder::Time(l), ViewData::Time(r)) => l.append_array(r),
			(TypedBuilder::Duration(l), ViewData::Duration(r)) => l.append_array(r),
			(TypedBuilder::IdentityId(l), ViewData::IdentityId(r)) => append_fixed_array(l, r)?,
			(TypedBuilder::Uuid4(l), ViewData::Uuid4(r)) => append_fixed_array(l, r)?,
			(TypedBuilder::Uuid7(l), ViewData::Uuid7(r)) => append_fixed_array(l, r)?,
			(
				TypedBuilder::DictionaryId {
					builder,
					..
				},
				ViewData::DictionaryId {
					container,
					..
				},
			) => append_fixed_array(builder, container)?,
			(
				TypedBuilder::Utf8 {
					builder,
					..
				},
				ViewData::Utf8 {
					container,
					..
				},
			) => append_varlen(builder, container)?,
			(
				TypedBuilder::Blob {
					builder,
					..
				},
				ViewData::Blob {
					container,
					..
				},
			) => append_varlen(builder, container)?,
			(TypedBuilder::Decimal(l), ViewData::Decimal(r)) => l.append_array(*r),
			(
				TypedBuilder::Any {
					builder,
					..
				},
				ViewData::Any {
					container,
					..
				},
			) => append_varlen(builder, container)?,
			(
				TypedBuilder::Digest {
					builder,
					inner: l_inner,
					accuracy: l_accuracy,
				},
				ViewData::Digest {
					container,
					inner: r_inner,
					accuracy: r_accuracy,
				},
			) if l_inner == r_inner && l_accuracy == r_accuracy => append_varlen(builder, container)?,
			_ => return internal_err!("column type mismatch"),
		}
		Ok(())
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

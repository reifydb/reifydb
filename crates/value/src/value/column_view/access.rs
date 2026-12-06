// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::any::type_name;

use arrow_array::Array;
use arrow_buffer::NullBuffer;

use crate::{
	error::{TypeError, ValueError},
	util::float_format::{format_f32, format_f64},
	value::{
		Value,
		column_view::{AsSlice, ColumnView, FromColumnView, ViewData, enum_get_value},
		container::{
			any_array, bool_array,
			decimal_array::{decimal_as_string, decimal_get_value},
			dictionary_array, digest_array, primitive,
			temporal_array::{self, dates, datetimes, durations, times},
			uuid_array::{self, identity_ids, uuid4s, uuid7s},
			varlen_array::{self, blob_as_string, blob_get_value, utf8_as_string, utf8_get_value},
			wide_int_array,
		},
		value_type::ValueType,
	},
};

impl<'a> ColumnView<'a> {
	pub fn array(&self) -> &'a dyn Array {
		match &self.data {
			ViewData::Bool(a) => *a,
			ViewData::Float32(a) => *a,
			ViewData::Float64(a) => *a,
			ViewData::Int1(a) => *a,
			ViewData::Int16(a) => *a,
			ViewData::Int32(a) => *a,
			ViewData::Int64(a) => *a,
			ViewData::Int128(a) => *a,
			ViewData::Uint1(a) => *a,
			ViewData::Uint16(a) => *a,
			ViewData::Uint32(a) => *a,
			ViewData::Uint64(a) => *a,
			ViewData::Uint128(a) => *a,
			ViewData::Utf8 {
				container,
				..
			} => *container,
			ViewData::Enum {
				container,
				..
			} => *container,
			ViewData::Date(a) => *a,
			ViewData::DateTime(a) => *a,
			ViewData::Time(a) => *a,
			ViewData::Duration(a) => *a,
			ViewData::IdentityId(a) => *a,
			ViewData::Uuid4(a) => *a,
			ViewData::Uuid7(a) => *a,
			ViewData::Blob {
				container,
				..
			} => *container,
			ViewData::Decimal(d) => d.array(),
			ViewData::Any {
				container,
				..
			} => *container,
			ViewData::DictionaryId {
				container,
				..
			} => *container,
			ViewData::Digest {
				container,
				..
			} => *container,
			ViewData::None {
				array,
			} => *array,
		}
	}

	pub fn len(&self) -> usize {
		self.array().len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}

	pub fn is_nullable(&self) -> bool {
		self.field.is_nullable()
	}

	pub fn logical_nulls(&self) -> Option<NullBuffer> {
		self.array().logical_nulls()
	}

	pub fn none_count(&self) -> usize {
		self.array().logical_null_count()
	}

	pub fn none_at(&self, index: usize) -> bool {
		match &self.data {
			ViewData::None {
				..
			} => true,
			_ => self.logical_nulls().is_some_and(|nulls| !(index < nulls.len() && nulls.is_valid(index))),
		}
	}

	pub fn base_type(&self) -> ValueType {
		match &self.data {
			ViewData::Bool(_) => ValueType::Bool,
			ViewData::Float32(_) => ValueType::Float32,
			ViewData::Float64(_) => ValueType::Float64,
			ViewData::Int1(_) => ValueType::Int1,
			ViewData::Int16(_) => ValueType::Int16,
			ViewData::Int32(_) => ValueType::Int32,
			ViewData::Int64(_) => ValueType::Int64,
			ViewData::Int128(_) => ValueType::Int128,
			ViewData::Uint1(_) => ValueType::Uint1,
			ViewData::Uint16(_) => ValueType::Uint16,
			ViewData::Uint32(_) => ValueType::Uint32,
			ViewData::Uint64(_) => ValueType::Uint64,
			ViewData::Uint128(_) => ValueType::Uint128,
			ViewData::Utf8 {
				..
			} => ValueType::Utf8,
			ViewData::Enum {
				r#enum,
				..
			} => ValueType::Enum(r#enum.clone()),
			ViewData::Date(_) => ValueType::Date,
			ViewData::DateTime(_) => ValueType::DateTime,
			ViewData::Time(_) => ValueType::Time,
			ViewData::Duration(_) => ValueType::Duration,
			ViewData::IdentityId(_) => ValueType::IdentityId,
			ViewData::Uuid4(_) => ValueType::Uuid4,
			ViewData::Uuid7(_) => ValueType::Uuid7,
			ViewData::Blob {
				..
			} => ValueType::Blob,
			ViewData::Decimal(d) => ValueType::decimal(d.precision(), d.scale()),
			ViewData::Any {
				declared_type,
				..
			} => declared_type.clone().unwrap_or(ValueType::Any),
			ViewData::DictionaryId {
				..
			} => ValueType::DictionaryId,
			ViewData::Digest {
				inner,
				accuracy,
				..
			} => ValueType::Digest {
				inner: Box::new(inner.clone()),
				accuracy: *accuracy,
			},
			ViewData::None {
				..
			} => ValueType::Any,
		}
	}

	pub fn get_type(&self) -> ValueType {
		match self.is_nullable() {
			true => ValueType::Option(Box::new(self.base_type())),
			false => self.base_type(),
		}
	}

	pub fn is_defined(&self, index: usize) -> bool {
		if self.none_at(index) {
			return false;
		}
		match &self.data {
			ViewData::Digest {
				container,
				..
			} => digest_array::is_defined(container, index),
			ViewData::None {
				..
			} => false,
			_ => index < self.len(),
		}
	}

	pub fn is_none(&self) -> bool {
		matches!(self.data, ViewData::None { .. })
	}

	pub fn is_untyped_none(&self) -> bool {
		match &self.data {
			ViewData::None {
				..
			} => true,
			ViewData::Any {
				declared_type: None,
				..
			} => self.logical_nulls().is_some_and(|nulls| nulls.null_count() == nulls.len()),
			_ => false,
		}
	}

	pub fn is_bool(&self) -> bool {
		self.get_type() == ValueType::Bool
	}

	pub fn is_utf8(&self) -> bool {
		self.get_type() == ValueType::Utf8
	}

	pub fn is_number(&self) -> bool {
		matches!(
			self.get_type(),
			ValueType::Float32
				| ValueType::Float64 | ValueType::Int1
				| ValueType::Int16 | ValueType::Int32
				| ValueType::Int64 | ValueType::Int128
				| ValueType::Uint1 | ValueType::Uint16
				| ValueType::Uint32 | ValueType::Uint64
				| ValueType::Uint128 | ValueType::Decimal { .. }
		)
	}

	pub fn is_text(&self) -> bool {
		self.get_type() == ValueType::Utf8
	}

	pub fn is_temporal(&self) -> bool {
		matches!(self.get_type(), ValueType::Date | ValueType::DateTime | ValueType::Time | ValueType::Duration)
	}

	pub fn is_uuid(&self) -> bool {
		matches!(self.get_type(), ValueType::Uuid4 | ValueType::Uuid7)
	}

	pub fn get_value(&self, index: usize) -> Value {
		if self.none_at(index) {
			return Value::None {
				inner: self.base_type(),
			};
		}
		match &self.data {
			ViewData::Bool(a) => bool_array::get_value(a, index),
			ViewData::Float32(a) => primitive::get_value(*a, index),
			ViewData::Float64(a) => primitive::get_value(*a, index),
			ViewData::Int1(a) => primitive::get_value(*a, index),
			ViewData::Int16(a) => primitive::get_value(*a, index),
			ViewData::Int32(a) => primitive::get_value(*a, index),
			ViewData::Int64(a) => primitive::get_value(*a, index),
			ViewData::Int128(a) => wide_int_array::get_value::<i128>(a, index),
			ViewData::Uint1(a) => primitive::get_value(*a, index),
			ViewData::Uint16(a) => primitive::get_value(*a, index),
			ViewData::Uint32(a) => primitive::get_value(*a, index),
			ViewData::Uint64(a) => primitive::get_value(*a, index),
			ViewData::Uint128(a) => wide_int_array::get_value::<u128>(a, index),
			ViewData::Utf8 {
				container,
				..
			} => utf8_get_value(container, index),
			ViewData::Enum {
				container,
				r#enum,
			} => enum_get_value(container, r#enum, index),
			ViewData::Date(a) => temporal_array::get_value(dates(a), index),
			ViewData::DateTime(a) => temporal_array::get_value(datetimes(a), index),
			ViewData::Time(a) => temporal_array::get_value(times(a), index),
			ViewData::Duration(a) => temporal_array::get_value(durations(a), index),
			ViewData::IdentityId(a) => uuid_array::identity_id_get_value(identity_ids(a), index),
			ViewData::Uuid4(a) => uuid_array::get_value(uuid4s(a), index),
			ViewData::Uuid7(a) => uuid_array::get_value(uuid7s(a), index),
			ViewData::Blob {
				container,
				..
			} => blob_get_value(container, index),
			ViewData::Decimal(d) => decimal_get_value(d, index),
			ViewData::Any {
				container,
				declared_type,
			} => any_array::get_value(container, declared_type.as_ref(), index),
			ViewData::DictionaryId {
				container,
				..
			} => dictionary_array::get_value(container, index),
			ViewData::Digest {
				container,
				..
			} => digest_array::get_value(container, index),
			ViewData::None {
				..
			} => Value::none(),
		}
	}

	pub fn values(&self) -> Vec<Value> {
		let none = Value::None {
			inner: self.base_type(),
		};
		let len = self.len();
		let nulls = self.logical_nulls();
		let defined =
			|index: usize| nulls.as_ref().is_none_or(|nulls| index < nulls.len() && nulls.is_valid(index));
		macro_rules! collect {
			($get:expr) => {
				(0..len).map(|index| {
					if defined(index) {
						$get(index)
					} else {
						none.clone()
					}
				})
				.collect()
			};
		}
		match &self.data {
			ViewData::Bool(a) => collect!(|i| bool_array::get_value(a, i)),
			ViewData::Float32(a) => collect!(|i| primitive::get_value(*a, i)),
			ViewData::Float64(a) => collect!(|i| primitive::get_value(*a, i)),
			ViewData::Int1(a) => collect!(|i| primitive::get_value(*a, i)),
			ViewData::Int16(a) => collect!(|i| primitive::get_value(*a, i)),
			ViewData::Int32(a) => collect!(|i| primitive::get_value(*a, i)),
			ViewData::Int64(a) => collect!(|i| primitive::get_value(*a, i)),
			ViewData::Int128(a) => collect!(|i| wide_int_array::get_value::<i128>(a, i)),
			ViewData::Uint1(a) => collect!(|i| primitive::get_value(*a, i)),
			ViewData::Uint16(a) => collect!(|i| primitive::get_value(*a, i)),
			ViewData::Uint32(a) => collect!(|i| primitive::get_value(*a, i)),
			ViewData::Uint64(a) => collect!(|i| primitive::get_value(*a, i)),
			ViewData::Uint128(a) => collect!(|i| wide_int_array::get_value::<u128>(a, i)),
			ViewData::Utf8 {
				container,
				..
			} => collect!(|i| utf8_get_value(container, i)),
			ViewData::Enum {
				container,
				r#enum,
			} => collect!(|i| enum_get_value(container, r#enum, i)),
			ViewData::Date(a) => {
				let values = dates(a);
				collect!(|i| temporal_array::get_value(values, i))
			}
			ViewData::DateTime(a) => {
				let values = datetimes(a);
				collect!(|i| temporal_array::get_value(values, i))
			}
			ViewData::Time(a) => {
				let values = times(a);
				collect!(|i| temporal_array::get_value(values, i))
			}
			ViewData::Duration(a) => {
				let values = durations(a);
				collect!(|i| temporal_array::get_value(values, i))
			}
			ViewData::IdentityId(a) => {
				let values = identity_ids(a);
				collect!(|i| uuid_array::identity_id_get_value(values, i))
			}
			ViewData::Uuid4(a) => {
				let values = uuid4s(a);
				collect!(|i| uuid_array::get_value(values, i))
			}
			ViewData::Uuid7(a) => {
				let values = uuid7s(a);
				collect!(|i| uuid_array::get_value(values, i))
			}
			ViewData::Blob {
				container,
				..
			} => collect!(|i| blob_get_value(container, i)),
			ViewData::Decimal(d) => collect!(|i| decimal_get_value(d, i)),
			ViewData::Any {
				container,
				declared_type,
			} => collect!(|i| any_array::get_value(container, declared_type.as_ref(), i)),
			ViewData::DictionaryId {
				container,
				..
			} => collect!(|i| dictionary_array::get_value(container, i)),
			ViewData::Digest {
				container,
				..
			} => collect!(|i| digest_array::get_value(container, i)),
			ViewData::None {
				..
			} => vec![none; len],
		}
	}

	pub fn as_string(&self, index: usize) -> String {
		if self.none_at(index) {
			return "none".to_string();
		}
		match &self.data {
			ViewData::Bool(a) => bool_array::as_string(a, index),
			ViewData::Float32(a) => {
				a.values().get(index).map_or_else(|| "none".to_string(), |&v| format_f32(v))
			}
			ViewData::Float64(a) => {
				a.values().get(index).map_or_else(|| "none".to_string(), |&v| format_f64(v))
			}
			ViewData::Int1(a) => primitive::as_string(*a, index),
			ViewData::Int16(a) => primitive::as_string(*a, index),
			ViewData::Int32(a) => primitive::as_string(*a, index),
			ViewData::Int64(a) => primitive::as_string(*a, index),
			ViewData::Int128(a) => wide_int_array::as_string::<i128>(a, index),
			ViewData::Uint1(a) => primitive::as_string(*a, index),
			ViewData::Uint16(a) => primitive::as_string(*a, index),
			ViewData::Uint32(a) => primitive::as_string(*a, index),
			ViewData::Uint64(a) => primitive::as_string(*a, index),
			ViewData::Uint128(a) => wide_int_array::as_string::<u128>(a, index),
			ViewData::Utf8 {
				container,
				..
			} => utf8_as_string(container, index),
			ViewData::Enum {
				container,
				..
			} => utf8_as_string(container, index),
			ViewData::Date(a) => temporal_array::as_string(dates(a), index),
			ViewData::DateTime(a) => temporal_array::as_string(datetimes(a), index),
			ViewData::Time(a) => temporal_array::as_string(times(a), index),
			ViewData::Duration(a) => temporal_array::as_string(durations(a), index),
			ViewData::IdentityId(a) => uuid_array::as_string(identity_ids(a), index),
			ViewData::Uuid4(a) => uuid_array::as_string(uuid4s(a), index),
			ViewData::Uuid7(a) => uuid_array::as_string(uuid7s(a), index),
			ViewData::Blob {
				container,
				..
			} => blob_as_string(container, index),
			ViewData::Decimal(d) => decimal_as_string(d, index),
			ViewData::Any {
				container,
				..
			} => any_array::as_string(container, index),
			ViewData::DictionaryId {
				container,
				..
			} => dictionary_array::as_string(container, index),
			ViewData::Digest {
				container,
				..
			} => digest_array::as_string(container, index),
			ViewData::None {
				..
			} => "none".to_string(),
		}
	}

	pub fn get_as<T: FromColumnView>(&self, index: usize) -> Result<Option<T>, ValueError> {
		if self.none_at(index) {
			return Ok(None);
		}
		T::from_column_view(self, index).map_err(|reason| {
			TypeError::ColumnRead {
				column_type: self.base_type(),
				target: type_name::<T>(),
				reason,
			}
			.into()
		})
	}

	pub fn get_str(&self, index: usize) -> Option<&'a str> {
		match &self.data {
			ViewData::Utf8 {
				container,
				..
			} if !self.none_at(index) => varlen_array::get(*container, index),
			_ => None,
		}
	}

	pub fn get_bytes(&self, index: usize) -> Option<&'a [u8]> {
		match &self.data {
			ViewData::Blob {
				container,
				..
			} if !self.none_at(index) => varlen_array::get(*container, index),
			_ => None,
		}
	}

	pub fn as_slice<T>(&self) -> &'a [T]
	where
		Self: AsSlice<'a, T>,
	{
		<Self as AsSlice<'a, T>>::as_slice(self)
	}

	pub fn iter(&self) -> impl Iterator<Item = Value> + '_ {
		(0..self.len()).map(move |index| self.get_value(index))
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	encoding::RowField,
	value::{Value, decimal::Decimal, dictionary::DictionaryEntryId, row_number::RowNumber},
};

use crate::row::{
	bytes::EncodedBytes,
	shape::RowShape,
	view::{RowBase, RowHeader},
};

impl RowBase {
	pub fn new(bytes: EncodedBytes, shape: RowShape, row_number: RowNumber) -> Self {
		let is_short = bytes.len() < shape.total_static_size();
		if is_short {
			panic!(
				"row {} holds {} bytes, shorter than the {} static bytes of its shape",
				row_number.0,
				bytes.len(),
				shape.total_static_size()
			);
		}
		Self {
			bytes,
			shape,
			row_number,
		}
	}

	pub fn shape(&self) -> &RowShape {
		&self.shape
	}

	pub fn bytes(&self) -> &EncodedBytes {
		&self.bytes
	}

	pub(crate) fn is_field_defined(&self, index: u16) -> bool {
		let index = usize::from(index);
		index < self.shape.field_count() && self.shape.is_defined(&self.bytes, index)
	}

	pub(crate) fn read<T>(&self, index: u16) -> Option<T>
	where
		T: RowField,
	{
		match self.is_field_defined(index) {
			true => Some(self.shape.get::<T>(&self.bytes, usize::from(index))),
			false => None,
		}
	}

	pub(crate) fn utf8(&self, index: u16) -> Option<&str> {
		match self.is_field_defined(index) {
			true => Some(self.shape.get_utf8(&self.bytes, usize::from(index))),
			false => None,
		}
	}

	pub(crate) fn blob(&self, index: u16) -> Option<&[u8]> {
		match self.is_field_defined(index) {
			true => Some(self.shape.get_blob_slice(&self.bytes, usize::from(index))),
			false => None,
		}
	}

	pub(crate) fn decimal(&self, index: u16) -> Option<Decimal> {
		match self.is_field_defined(index) {
			true => Some(self.shape.get_decimal(&self.bytes, usize::from(index))),
			false => None,
		}
	}

	pub(crate) fn dictionary_id(&self, index: u16) -> Option<DictionaryEntryId> {
		match self.is_field_defined(index) {
			true => Some(self.shape.get_dictionary_id(&self.bytes, usize::from(index))),
			false => None,
		}
	}

	pub(crate) fn header(&self, value: RowHeader) -> Value {
		let carried = self.shape.family().system_columns().contains(&value.system_column());
		let bytes: &[u8] = &self.bytes;
		match (carried, value) {
			(false, _) => Value::none_of(value.value_type()),
			(true, RowHeader::CreatedAt) => Value::DateTime(self.shape.created_at(bytes)),
			(true, RowHeader::UpdatedAt) => Value::DateTime(self.shape.updated_at(bytes)),
			(true, RowHeader::Time) => match self.shape.time(bytes) {
				Some(time) => Value::DateTime(time),
				None => Value::none_of(value.value_type()),
			},
			(true, RowHeader::Sequence) => Value::Uint64(self.shape.sequence(bytes)),
		}
	}

	pub(crate) fn value(&self, index: u16) -> Value {
		let index = usize::from(index);
		let Some(field) = self.shape.get_field(index) else {
			return Value::none();
		};
		match self.shape.is_defined(&self.bytes, index) {
			true => self.shape.get_value(&self.bytes, index),
			false => Value::none_of(field.constraint.get_type()),
		}
	}
}

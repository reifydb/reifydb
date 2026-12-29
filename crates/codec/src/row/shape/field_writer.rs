// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	encoding::RowField,
	reifydb_assertions,
	value::{Value, constraint::Constraint, dictionary::DictionaryEntryId, value_type::ValueType},
};

use super::RowShape;
use crate::{error::EncodeError, row::bytes::RowBuilder};

pub struct FieldWriter<'shape> {
	shape: &'shape RowShape,
	index: usize,
	offset: usize,
	valid_byte: usize,
	valid_bit: u8,
	field_type: ValueType,
	id_type: ValueType,
}

impl RowShape {
	pub fn field_writer(&self, index: usize) -> FieldWriter<'_> {
		let field = &self.fields()[index];
		FieldWriter {
			shape: self,
			index,
			offset: field.offset as usize,
			valid_byte: self.header_size() + index / 8,
			valid_bit: 1 << (index % 8),
			field_type: field.constraint.get_type(),
			id_type: match field.constraint.constraint() {
				Some(Constraint::Dictionary(_, id_type)) => id_type.clone(),
				_ => ValueType::Uint32,
			},
		}
	}
}

impl FieldWriter<'_> {
	#[inline(always)]
	pub fn write(&self, row: &mut impl RowBuilder, value: &Value) -> Result<(), EncodeError> {
		reifydb_assertions! {
			assert!(
				row.len() >= self.shape.total_static_size(),
				"row/shape size mismatch: row.len()={} < total_static_size()={}",
				row.len(),
				self.shape.total_static_size()
			);
		}
		match (&self.field_type, value) {
			(ValueType::Bool, Value::Bool(v)) => self.put(row, *v),
			(ValueType::Float32, Value::Float32(v)) => self.put(row, v.value()),
			(ValueType::Float64, Value::Float64(v)) => self.put(row, v.value()),
			(ValueType::Int8, Value::Int8(v)) => self.put(row, *v),
			(ValueType::Int16, Value::Int16(v)) => self.put(row, *v),
			(ValueType::Int32, Value::Int32(v)) => self.put(row, *v),
			(ValueType::Int64, Value::Int64(v)) => self.put(row, *v),
			(ValueType::Int128, Value::Int128(v)) => self.put(row, *v),
			(ValueType::Uint8, Value::Uint8(v)) => self.put(row, *v),
			(ValueType::Uint16, Value::Uint16(v)) => self.put(row, *v),
			(ValueType::Uint32, Value::Uint32(v)) => self.put(row, *v),
			(ValueType::Uint64, Value::Uint64(v)) => self.put(row, *v),
			(ValueType::Uint128, Value::Uint128(v)) => self.put(row, *v),
			(ValueType::Date, Value::Date(v)) => self.put(row, *v),
			(ValueType::DateTime, Value::DateTime(v)) => self.put(row, *v),
			(ValueType::Time, Value::Time(v)) => self.put(row, *v),
			(ValueType::Duration, Value::Duration(v)) => self.put(row, *v),
			(ValueType::Uuid4, Value::Uuid4(v)) => self.put(row, *v),
			(ValueType::Uuid7, Value::Uuid7(v)) => self.put(row, *v),
			(ValueType::IdentityId, Value::IdentityId(v)) => self.put(row, *v),
			(ValueType::DictionaryId(_), Value::DictionaryId(id, _)) => self.write_id(row, id),
			_ => return self.write_rare(row, value),
		}
		Ok(())
	}

	#[inline(never)]
	fn write_rare(&self, row: &mut impl RowBuilder, value: &Value) -> Result<(), EncodeError> {
		match (&self.field_type, value) {
			(ValueType::Utf8, Value::Utf8(v)) => self.shape.set_utf8(row, self.index, v),
			(ValueType::Blob, Value::Blob(v)) => self.shape.set_blob(row, self.index, v),
			(
				ValueType::Decimal {
					..
				},
				Value::Decimal(v),
			) => self.shape.set_decimal(row, self.index, v),
			(
				ValueType::Digest {
					..
				},
				Value::Digest(v),
			) => self.shape.set_digest(row, self.index, v),
			(
				ValueType::Any,
				Value::None {
					inner: ValueType::Any,
				},
			) => self.shape.set_none(row, self.index),
			(
				ValueType::Any,
				Value::Any(_)
				| Value::None {
					..
				},
			) => self.shape.set_any(row, self.index, value)?,
			(
				ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_) | ValueType::Enum(_),
				value,
			) => self.mismatch(value),
			(
				_,
				Value::None {
					..
				},
			) => self.shape.set_none(row, self.index),
			(_, value) => self.mismatch(value),
		}
		Ok(())
	}

	pub(crate) fn write_id(&self, row: &mut impl RowBuilder, id: &DictionaryEntryId) {
		let raw = id.to_u128();
		let written = match self.id_type {
			ValueType::Uint8 => u8::try_from(raw).map(|v| self.put(row, v)),
			ValueType::Uint16 => u16::try_from(raw).map(|v| self.put(row, v)),
			ValueType::Uint64 => u64::try_from(raw).map(|v| self.put(row, v)),
			ValueType::Uint128 => {
				self.put(row, raw);
				Ok(())
			}
			_ => u32::try_from(raw).map(|v| self.put(row, v)),
		};
		if written.is_err() {
			panic!("dictionary id {raw} does not fit the {} id slot of field {}", self.id_type, self.index);
		}
	}

	#[inline]
	fn put<T: RowField>(&self, row: &mut impl RowBuilder, value: T) {
		let bytes = row.as_mut_slice();
		bytes[self.valid_byte] |= self.valid_bit;
		value.write_le(&mut bytes[self.offset..self.offset + T::ENCODED_SIZE]);
	}

	fn mismatch(&self, value: &Value) -> ! {
		unreachable!(
			"set_value type mismatch at index {}: column name={:?} declared_type={:?}, value={value:?}",
			self.index,
			self.shape.fields()[self.index].name,
			self.field_type,
		)
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod check;

use reifydb_value::{
	encoding::RowField,
	error::{Diagnostic, ValueError},
	value::{
		Value,
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		dictionary::DictionaryEntryId,
		digest::Digest,
		duration::Duration,
		identity::{IdentityId, IdentityKind},
		row_number::RowNumber,
		system_columns::SystemColumn,
		time::Time,
		try_from::TryFromValue,
		uuid::{Uuid4, Uuid7},
		value_type::ValueType,
	},
};
use smallvec::SmallVec;

use crate::row::{bytes::EncodedBytes, shape::RowShape};

pub const OVERLAY_INLINE_CAP: usize = 4;

const BASE_COUNT_MAX: usize = u8::MAX as usize + 1;

const OVERLAY_COUNT_MAX: usize = u16::MAX as usize + 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RowOverlayIndex(u16);

impl RowOverlayIndex {
	pub const FIRST: RowOverlayIndex = RowOverlayIndex(0);
}

impl TryFrom<usize> for RowOverlayIndex {
	type Error = ValueError;

	fn try_from(index: usize) -> Result<Self, Self::Error> {
		u16::try_from(index).map(RowOverlayIndex).map_err(|_| {
			ValueError(Box::new(Diagnostic {
				code: "INTERNAL_ERROR".to_string(),
				message: format!("overlay index {} is past what a row slot can name", index),
				..Diagnostic::default()
			}))
		})
	}
}

impl From<RowOverlayIndex> for usize {
	fn from(index: RowOverlayIndex) -> Self {
		usize::from(index.0)
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowSlot {
	Base {
		base: u8,
		index: u16,
	},
	Overlay(RowOverlayIndex),
	Header {
		base: u8,
		value: RowHeader,
	},
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowHeader {
	CreatedAt,
	UpdatedAt,
	Time,
	Sequence,
}

impl RowHeader {
	fn value_type(self) -> ValueType {
		match self {
			RowHeader::CreatedAt | RowHeader::UpdatedAt | RowHeader::Time => ValueType::DateTime,
			RowHeader::Sequence => ValueType::Uint64,
		}
	}

	fn system_column(self) -> SystemColumn {
		match self {
			RowHeader::CreatedAt => SystemColumn::CreatedAt,
			RowHeader::UpdatedAt => SystemColumn::UpdatedAt,
			RowHeader::Time => SystemColumn::Time,
			RowHeader::Sequence => SystemColumn::Sequence,
		}
	}
}

#[derive(Debug, Clone)]
pub struct RowBase {
	bytes: EncodedBytes,
	shape: RowShape,
	row_number: RowNumber,
}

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

	fn is_field_defined(&self, index: u16) -> bool {
		let index = usize::from(index);
		index < self.shape.field_count() && self.shape.is_defined(&self.bytes, index)
	}

	fn read<T>(&self, index: u16) -> Option<T>
	where
		T: RowField,
	{
		match self.is_field_defined(index) {
			true => Some(self.shape.get::<T>(&self.bytes, usize::from(index))),
			false => None,
		}
	}

	fn utf8(&self, index: u16) -> Option<&str> {
		match self.is_field_defined(index) {
			true => Some(self.shape.get_utf8(&self.bytes, usize::from(index))),
			false => None,
		}
	}

	fn blob(&self, index: u16) -> Option<&[u8]> {
		match self.is_field_defined(index) {
			true => Some(self.shape.get_blob_slice(&self.bytes, usize::from(index))),
			false => None,
		}
	}

	fn decimal(&self, index: u16) -> Option<Decimal> {
		match self.is_field_defined(index) {
			true => Some(self.shape.get_decimal(&self.bytes, usize::from(index))),
			false => None,
		}
	}

	fn dictionary_id(&self, index: u16) -> Option<DictionaryEntryId> {
		match self.is_field_defined(index) {
			true => Some(self.shape.get_dictionary_id(&self.bytes, usize::from(index))),
			false => None,
		}
	}

	fn header(&self, value: RowHeader) -> Value {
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

	fn value(&self, index: u16) -> Value {
		let index = usize::from(index);
		let Some(field) = self.shape.get_field(index) else {
			return Value::none();
		};
		match self.shape.is_defined(&self.bytes, index) {
			true => self.shape.get_value(&self.bytes, index),
			false => Value::none_of(field.constraint.get_type().inner_type().clone()),
		}
	}
}

enum Located<'row> {
	Field {
		base: &'row RowBase,
		index: u16,
	},
	Overlay(&'row Value),
	Header(Value),
}

#[derive(Debug, Clone)]
pub struct Row {
	bases: SmallVec<[RowBase; 2]>,
	overlay: SmallVec<[Value; OVERLAY_INLINE_CAP]>,
}

impl Row {
	pub fn new(bases: SmallVec<[RowBase; 2]>, overlay: SmallVec<[Value; OVERLAY_INLINE_CAP]>) -> Self {
		let is_base_count_over = bases.len() > BASE_COUNT_MAX;
		if is_base_count_over {
			panic!("a row holds {} bases, more than a base number can name", bases.len());
		}
		let is_overlay_count_over = overlay.len() > OVERLAY_COUNT_MAX;
		if is_overlay_count_over {
			panic!("a row holds {} overlay values, more than an overlay index can name", overlay.len());
		}
		Self {
			bases,
			overlay,
		}
	}

	pub fn bases(&self) -> &[RowBase] {
		&self.bases
	}

	pub fn overlay(&self) -> &[Value] {
		&self.overlay
	}

	pub fn into_parts(self) -> (SmallVec<[RowBase; 2]>, SmallVec<[Value; OVERLAY_INLINE_CAP]>) {
		(self.bases, self.overlay)
	}

	pub fn charge_size(&self) -> usize {
		let base_bytes: usize = self.bases.iter().map(|base| base.bytes.len()).sum();
		let spilled = match self.overlay.spilled() {
			true => self.overlay.capacity() * size_of::<Value>(),
			false => 0,
		};
		base_bytes + spilled + self.overlay.iter().map(value_heap_size).sum::<usize>()
	}

	pub fn overlay_size(&self) -> usize {
		let spilled = match self.overlay.spilled() {
			true => self.overlay.capacity() * size_of::<Value>(),
			false => 0,
		};
		size_of::<Row>() + spilled + self.overlay.iter().map(value_heap_size).sum::<usize>()
	}

	pub fn row_number(&self, base: u8) -> RowNumber {
		match self.bases.get(usize::from(base)) {
			Some(row_base) => row_base.row_number,
			None => panic!("base {base} is past the {} bases of the row", self.bases.len()),
		}
	}

	pub fn is_defined(&self, slot: RowSlot) -> bool {
		match self.locate(slot) {
			Located::Field {
				base,
				index,
			} => base.is_field_defined(index),
			Located::Overlay(Value::None {
				..
			}) => false,
			Located::Overlay(_) => true,
			Located::Header(Value::None {
				..
			}) => false,
			Located::Header(_) => true,
		}
	}

	pub fn utf8(&self, slot: RowSlot) -> Option<&str> {
		match self.locate(slot) {
			Located::Field {
				base,
				index,
			} => base.utf8(index),
			Located::Overlay(value) => overlay_utf8(slot, value),
			Located::Header(value) => {
				panic!("{slot:?} holds a {} value, read as {}", value.get_type(), ValueType::Utf8)
			}
		}
	}

	pub fn blob(&self, slot: RowSlot) -> Option<&[u8]> {
		match self.locate(slot) {
			Located::Field {
				base,
				index,
			} => base.blob(index),
			Located::Overlay(value) => overlay_blob(slot, value),
			Located::Header(value) => {
				panic!("{slot:?} holds a {} value, read as {}", value.get_type(), ValueType::Blob)
			}
		}
	}

	pub fn bool(&self, slot: RowSlot) -> Option<bool> {
		self.read(slot)
	}

	pub fn u8(&self, slot: RowSlot) -> Option<u8> {
		self.read(slot)
	}

	pub fn u16(&self, slot: RowSlot) -> Option<u16> {
		self.read(slot)
	}

	pub fn u32(&self, slot: RowSlot) -> Option<u32> {
		self.read(slot)
	}

	pub fn u64(&self, slot: RowSlot) -> Option<u64> {
		self.read(slot)
	}

	pub fn u128(&self, slot: RowSlot) -> Option<u128> {
		self.read(slot)
	}

	pub fn i8(&self, slot: RowSlot) -> Option<i8> {
		self.read(slot)
	}

	pub fn i16(&self, slot: RowSlot) -> Option<i16> {
		self.read(slot)
	}

	pub fn i32(&self, slot: RowSlot) -> Option<i32> {
		self.read(slot)
	}

	pub fn i64(&self, slot: RowSlot) -> Option<i64> {
		self.read(slot)
	}

	pub fn i128(&self, slot: RowSlot) -> Option<i128> {
		self.read(slot)
	}

	pub fn f32(&self, slot: RowSlot) -> Option<f32> {
		self.read(slot)
	}

	pub fn f64(&self, slot: RowSlot) -> Option<f64> {
		self.read(slot)
	}

	pub fn decimal(&self, slot: RowSlot) -> Option<Decimal> {
		match self.locate(slot) {
			Located::Field {
				base,
				index,
			} => base.decimal(index),
			Located::Overlay(value) => overlay_read(slot, value),
			Located::Header(value) => overlay_read(slot, &value),
		}
	}

	pub fn date(&self, slot: RowSlot) -> Option<Date> {
		self.read(slot)
	}

	pub fn datetime(&self, slot: RowSlot) -> Option<DateTime> {
		self.read(slot)
	}

	pub fn time(&self, slot: RowSlot) -> Option<Time> {
		self.read(slot)
	}

	pub fn duration(&self, slot: RowSlot) -> Option<Duration> {
		self.read(slot)
	}

	pub fn dictionary_id(&self, slot: RowSlot) -> Option<DictionaryEntryId> {
		match self.locate(slot) {
			Located::Field {
				base,
				index,
			} => base.dictionary_id(index),
			Located::Overlay(value) => overlay_dictionary_id(slot, value),
			Located::Header(value) => overlay_dictionary_id(slot, &value),
		}
	}

	pub fn uuid4(&self, slot: RowSlot) -> Option<Uuid4> {
		self.read(slot)
	}

	pub fn uuid7(&self, slot: RowSlot) -> Option<Uuid7> {
		self.read(slot)
	}

	pub fn identity_id(&self, slot: RowSlot) -> Option<IdentityId> {
		self.read(slot)
	}

	pub fn identity_kind(&self, slot: RowSlot) -> Option<IdentityKind> {
		self.read(slot)
	}

	pub fn value(&self, slot: RowSlot) -> Value {
		match self.locate(slot) {
			Located::Field {
				base,
				index,
			} => base.value(index),
			Located::Overlay(value) => value.clone(),
			Located::Header(value) => value,
		}
	}

	fn read<T>(&self, slot: RowSlot) -> Option<T>
	where
		T: RowField + TryFromValue,
	{
		match self.locate(slot) {
			Located::Field {
				base,
				index,
			} => base.read::<T>(index),
			Located::Overlay(value) => overlay_read(slot, value),
			Located::Header(value) => overlay_read(slot, &value),
		}
	}

	fn locate(&self, slot: RowSlot) -> Located<'_> {
		match slot {
			RowSlot::Base {
				base,
				index,
			} => match self.bases.get(usize::from(base)) {
				Some(row_base) => Located::Field {
					base: row_base,
					index,
				},
				None => panic!("{slot:?} is past the {} bases of the row", self.bases.len()),
			},
			RowSlot::Overlay(index) => match self.overlay.get(usize::from(index)) {
				Some(value) => Located::Overlay(value),
				None => panic!("{slot:?} is past the {} overlay values of the row", self.overlay.len()),
			},
			RowSlot::Header {
				base,
				value,
			} => match self.bases.get(usize::from(base)) {
				Some(row_base) => Located::Header(row_base.header(value)),
				None => panic!("{slot:?} is past the {} bases of the row", self.bases.len()),
			},
		}
	}
}

impl PartialEq for Row {
	fn eq(&self, other: &Self) -> bool {
		let mine: Vec<Value> = self.compared_values().collect();
		let theirs: Vec<Value> = other.compared_values().collect();
		mine.len() == theirs.len() && mine.iter().zip(&theirs).all(|(a, b)| same_value(a, b))
	}
}

impl Row {
	fn compared_values(&self) -> impl Iterator<Item = Value> + '_ {
		self.bases
			.iter()
			.flat_map(|base| (0..base.shape.field_count()).map(move |index| base.value(index as u16)))
			.chain(self.overlay.iter().cloned())
	}
}

fn same_value(a: &Value, b: &Value) -> bool {
	match (a, b) {
		(
			Value::None {
				..
			},
			Value::None {
				..
			},
		) => true,
		_ => a == b,
	}
}

fn value_heap_size(value: &Value) -> usize {
	match value {
		Value::Utf8(text) => text.len(),
		Value::Blob(blob) => blob.len(),
		Value::Enum(variant) => variant.r#enum.len() + variant.variant.len(),
		Value::Any(inner) => size_of::<Value>() + value_heap_size(inner),
		Value::Digest(_) => size_of::<Digest>(),
		Value::List(items) | Value::Tuple(items) => {
			items.len() * size_of::<Value>() + items.iter().map(value_heap_size).sum::<usize>()
		}
		Value::Record(fields) => fields
			.iter()
			.map(|(name, field)| size_of::<(String, Value)>() + name.len() + value_heap_size(field))
			.sum(),
		_ => 0,
	}
}

fn overlay_read<T>(slot: RowSlot, value: &Value) -> Option<T>
where
	T: TryFromValue,
{
	match value {
		Value::None {
			..
		} => None,
		defined => match T::try_from_value(defined) {
			Ok(read) => Some(read),
			Err(error) => panic!("{slot:?} holds a {} value: {error}", defined.get_type()),
		},
	}
}

fn overlay_utf8(slot: RowSlot, value: &Value) -> Option<&str> {
	match value {
		Value::Utf8(text) => Some(text.as_str()),
		Value::None {
			..
		} => None,
		other => panic!("{slot:?} holds a {} value, read as {}", other.get_type(), ValueType::Utf8),
	}
}

fn overlay_blob(slot: RowSlot, value: &Value) -> Option<&[u8]> {
	match value {
		Value::Blob(blob) => Some(blob.as_bytes()),
		Value::None {
			..
		} => None,
		other => panic!("{slot:?} holds a {} value, read as {}", other.get_type(), ValueType::Blob),
	}
}

fn overlay_dictionary_id(slot: RowSlot, value: &Value) -> Option<DictionaryEntryId> {
	match value {
		Value::DictionaryId(id) => Some(*id),
		Value::None {
			..
		} => None,
		other => panic!("{slot:?} holds a {} value, read as {}", other.get_type(), ValueType::DictionaryId),
	}
}

#[cfg(test)]
mod tests;

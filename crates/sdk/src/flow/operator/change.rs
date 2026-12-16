// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use core::{ops::Range, slice, str};

use postcard::from_bytes;
use reifydb_codec::row::shape::{Inner, RowShape};
use reifydb_value::{
	encoding::RowField,
	reifydb_assertions,
	value::{
		datetime::DateTime,
		decimal::Decimal,
		dictionary::{DictionaryEntryId, DictionaryId},
		diff_type::DiffType,
		row_number::RowNumber,
		system_columns::{RowNumbers, RowTimes},
		value_type::ValueType,
	},
};

use crate::{
	common::{buffer_check::malformed, extern_c::wire::buffer::ExternCBuffer},
	error::SdkError,
	flow::extern_c::wire::change::{ExternCChange, ExternCDiff, ExternCOrigin, ExternCRows},
};

#[derive(Clone)]
pub struct BorrowedChange<'a> {
	extern_c: &'a ExternCChange,
	shape: RowShape,
	dictionaries: &'a [u64],
}

impl<'a> BorrowedChange<'a> {
	/// # Safety
	///
	/// `ptr` must be non-null and point to a valid `ExternCChange` whose backing
	/// buffers remain live for the lifetime `'a`.
	pub unsafe fn from_raw(ptr: *const ExternCChange) -> Result<Self, SdkError> {
		reifydb_assertions! {
			assert!(!ptr.is_null(), "BorrowedChange::from_raw: null pointer");
		}
		// SAFETY: the `from_raw` contract above makes `ptr` non-null and a live, initialized
		// `ExternCChange` that outlives `'a`.
		let extern_c: &'a ExternCChange = unsafe { &*ptr };
		// SAFETY: `shape` is a host-produced descriptor kept live for `'a` by the `from_raw` contract.
		let shape_bytes = unsafe { read_buffer(&extern_c.shape) };
		let shape = decode_shape(shape_bytes)?;
		let dictionaries = if extern_c.field_dictionaries.is_null() || shape.field_count() == 0 {
			&[][..]
		} else {
			// SAFETY: the host marshal writes one `u64` per shape field and keeps the array live for `'a`
			// under the `from_raw` contract.
			unsafe { slice::from_raw_parts(extern_c.field_dictionaries, shape.field_count()) }
		};
		let change = Self {
			extern_c,
			shape,
			dictionaries,
		};
		for diff in change.diffs() {
			diff.pre().check_rows()?;
			diff.post().check_rows()?;
		}
		Ok(change)
	}

	pub fn origin(&self) -> ExternCOrigin {
		self.extern_c.origin
	}

	pub fn diff_count(&self) -> usize {
		self.extern_c.diff_count
	}

	pub fn diffs(&self) -> BorrowedDiffIter<'_, 'a> {
		BorrowedDiffIter {
			change: self,
			indices: 0..self.extern_c.diff_count,
		}
	}

	pub(crate) fn diff_at(&self, index: usize) -> Option<BorrowedDiff<'a>> {
		if index >= self.extern_c.diff_count {
			return None;
		}
		// SAFETY: `diffs` is the `diff_count`-element `ExternCDiff` array `marshal_change` wrote and fully
		// initialized; `index < diff_count` keeps the offset inside it.
		let diff: &'a ExternCDiff = unsafe { &*self.extern_c.diffs.add(index) };
		Some(BorrowedDiff {
			extern_c: diff,
			shape: self.shape.clone(),
			dictionaries: self.dictionaries,
		})
	}
}

pub struct BorrowedDiffIter<'c, 'a> {
	change: &'c BorrowedChange<'a>,
	indices: Range<usize>,
}

impl<'a> Iterator for BorrowedDiffIter<'_, 'a> {
	type Item = BorrowedDiff<'a>;

	fn next(&mut self) -> Option<BorrowedDiff<'a>> {
		let index = self.indices.next()?;
		self.change.diff_at(index)
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		(0, self.indices.size_hint().1)
	}
}

pub(crate) fn decode_shape(bytes: &[u8]) -> Result<RowShape, SdkError> {
	let inner: Inner =
		from_bytes(bytes).map_err(|err| malformed(format!("extern-c row shape does not decode: {err}")))?;
	let shape = RowShape::from_parts(inner.family, inner.fingerprint, inner.fields);
	check_shape(&shape)?;
	Ok(shape)
}

fn check_shape(shape: &RowShape) -> Result<(), SdkError> {
	let static_size = shape.total_static_size();
	if shape.data_offset() > static_size {
		return Err(malformed(format!(
			"extern-c row shape has a {} byte header and bitvec in a {static_size} byte static section",
			shape.data_offset()
		)));
	}
	for field in shape.fields() {
		let end = field.offset as usize + field.size as usize;
		if (field.offset as usize) < shape.data_offset() || end > static_size {
			return Err(malformed(format!(
				"extern-c row shape field {} spans {}..{end}, outside {}..{static_size}",
				field.name,
				field.offset,
				shape.data_offset()
			)));
		}
	}
	Ok(())
}

#[derive(Clone)]
pub struct BorrowedDiff<'a> {
	extern_c: &'a ExternCDiff,
	shape: RowShape,
	dictionaries: &'a [u64],
}

impl<'a> BorrowedDiff<'a> {
	pub fn kind(&self) -> DiffType {
		self.extern_c.diff_type
	}

	pub fn pre(&self) -> BorrowedColumns<'a> {
		BorrowedColumns {
			extern_c: &self.extern_c.pre,
			shape: self.shape.clone(),
			dictionaries: self.dictionaries,
			present: self.kind() != DiffType::Insert,
		}
	}

	pub fn post(&self) -> BorrowedColumns<'a> {
		BorrowedColumns {
			extern_c: &self.extern_c.post,
			shape: self.shape.clone(),
			dictionaries: self.dictionaries,
			present: self.kind() != DiffType::Remove,
		}
	}
}

#[derive(Clone)]
pub struct BorrowedColumns<'a> {
	extern_c: &'a ExternCRows,
	shape: RowShape,
	dictionaries: &'a [u64],
	present: bool,
}

impl<'a> BorrowedColumns<'a> {
	pub fn row_count(&self) -> usize {
		self.extern_c.row_count
	}

	pub fn column_count(&self) -> usize {
		match self.present {
			true => self.shape.field_count(),
			false => 0,
		}
	}

	pub fn is_empty(&self) -> bool {
		self.extern_c.row_count == 0
	}

	pub fn row_numbers(&self) -> RowNumbers<'a> {
		if self.extern_c.row_numbers.is_null() || self.extern_c.row_count == 0 {
			return RowNumbers::EMPTY;
		}
		// SAFETY: `row_numbers` is non-null here and the host marshal writes exactly `row_count`
		// entries; `RowNumber` is `repr(transparent)` over `u64`.
		let values = unsafe {
			slice::from_raw_parts(self.extern_c.row_numbers.cast::<RowNumber>(), self.extern_c.row_count)
		};
		RowNumbers::new(values, None)
	}

	pub fn times(&self) -> RowTimes<'a> {
		if self.extern_c.times.is_null() || self.extern_c.row_count == 0 {
			return RowTimes::EMPTY;
		}
		// SAFETY: `times` is non-null here and the host marshal writes exactly `row_count` entries;
		// `DateTime` is `repr(transparent)` over `i64`.
		let values = unsafe {
			slice::from_raw_parts(self.extern_c.times.cast::<DateTime>(), self.extern_c.row_count)
		};
		// SAFETY: `times_defined` is a host-produced descriptor kept live for `'a` by the
		// `from_raw` contract.
		let defined = unsafe { read_buffer(&self.extern_c.times_defined) };
		RowTimes::new(values, (!defined.is_empty()).then_some((defined, 0)))
	}

	fn row_buffers(&self) -> &'a [ExternCBuffer] {
		if self.extern_c.rows.is_null() || self.extern_c.row_count == 0 {
			&[]
		} else {
			// SAFETY: `rows` is non-null here and the host marshal writes exactly `row_count` row
			// descriptors, kept live for `'a` by the `from_raw` contract.
			unsafe { slice::from_raw_parts(self.extern_c.rows, self.extern_c.row_count) }
		}
	}

	pub fn row_bytes(&self, index: usize) -> Option<&'a [u8]> {
		// SAFETY: every row descriptor is host-produced and kept live for `'a` by the `from_raw` contract.
		self.row_buffers().get(index).map(|buf| unsafe { read_buffer(buf) })
	}

	fn check_rows(&self) -> Result<(), SdkError> {
		if self.extern_c.row_count > 0 && self.extern_c.rows.is_null() {
			return Err(malformed(format!(
				"extern-c rows hold {} rows and no row array",
				self.row_count()
			)));
		}
		let static_size = self.shape.total_static_size();
		let dynamic_start = self.shape.dynamic_section_start();
		for index in 0..self.row_count() {
			let row = self.row_bytes(index).unwrap_or(&[]);
			if row.len() < static_size {
				return Err(malformed(format!(
					"extern-c row {index} holds {} bytes, short of the {static_size} byte static section",
					row.len()
				)));
			}
			for (field_index, field) in self.shape.fields().iter().enumerate() {
				if !is_dynamic(&field.constraint.get_type()) || !self.shape.is_defined(row, field_index)
				{
					continue;
				}
				let (offset, len) = dynamic_ref(row, field.offset as usize);
				let end = dynamic_start.checked_add(offset).and_then(|start| start.checked_add(len));
				if end.is_none_or(|end| end > row.len()) {
					return Err(malformed(format!(
						"extern-c row {index} field {} spans {offset}+{len} past its {} bytes",
						field.name,
						row.len()
					)));
				}
			}
		}
		Ok(())
	}

	pub fn columns(&self) -> BorrowedColumnIter<'_, 'a> {
		BorrowedColumnIter {
			rows: self,
			indices: 0..self.column_count(),
		}
	}

	pub fn column(&self, name: &str) -> Option<BorrowedColumn<'a>> {
		self.shape.find_field_index(name).filter(|_| self.present).map(|index| BorrowedColumn {
			rows: self.clone(),
			index,
		})
	}
}

pub struct BorrowedColumnIter<'c, 'a> {
	rows: &'c BorrowedColumns<'a>,
	indices: Range<usize>,
}

impl<'a> Iterator for BorrowedColumnIter<'_, 'a> {
	type Item = BorrowedColumn<'a>;

	fn next(&mut self) -> Option<BorrowedColumn<'a>> {
		let index = self.indices.next()?;
		Some(BorrowedColumn {
			rows: self.rows.clone(),
			index,
		})
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.indices.size_hint()
	}
}

#[derive(Clone)]
pub struct BorrowedColumn<'a> {
	rows: BorrowedColumns<'a>,
	index: usize,
}

impl<'a> BorrowedColumn<'a> {
	pub fn index(&self) -> usize {
		self.index
	}

	pub fn name(&self) -> &str {
		&self.rows.shape.fields()[self.index].name
	}

	pub fn field_type(&self) -> ValueType {
		self.rows.shape.fields()[self.index].constraint.get_type()
	}

	pub fn row_count(&self) -> usize {
		self.rows.row_count()
	}

	fn row(&self, row: usize) -> Result<&'a [u8], SdkError> {
		self.rows.row_bytes(row).ok_or_else(|| {
			SdkError::InvalidInput(format!(
				"row {row} is out of range for column {} with {} rows",
				self.name(),
				self.row_count()
			))
		})
	}

	pub fn defined_at(&self, row: usize) -> Result<bool, SdkError> {
		Ok(self.rows.shape.is_defined(self.row(row)?, self.index))
	}

	pub fn dictionary(&self) -> Option<DictionaryId> {
		match (self.field_type(), self.rows.dictionaries.get(self.index)) {
			(ValueType::DictionaryId(_), Some(&id)) if id != 0 => Some(DictionaryId(id)),
			_ => None,
		}
	}

	pub(crate) fn fixed_at<T: RowField>(&self, row: usize) -> Result<Option<T>, SdkError> {
		let bytes = self.row(row)?;
		if !self.rows.shape.is_defined(bytes, self.index) {
			return Ok(None);
		}
		Ok(Some(self.rows.shape.get::<T>(bytes, self.index)))
	}

	pub(crate) fn decimal_at(&self, row: usize) -> Result<Option<Decimal>, SdkError> {
		let bytes = self.row(row)?;
		if !self.rows.shape.is_defined(bytes, self.index) {
			return Ok(None);
		}
		Ok(Some(self.rows.shape.get_decimal(bytes, self.index)))
	}

	pub(crate) fn bytes_at(&self, row: usize) -> Result<Option<&'a [u8]>, SdkError> {
		let bytes = self.row(row)?;
		if !self.rows.shape.is_defined(bytes, self.index) {
			return Ok(None);
		}
		let field = &self.rows.shape.fields()[self.index];
		let (offset, len) = dynamic_ref(bytes, field.offset as usize);
		let start = self.rows.shape.dynamic_section_start() + offset;
		Ok(Some(&bytes[start..start + len]))
	}

	pub(crate) fn str_at(&self, row: usize) -> Result<Option<&'a str>, SdkError> {
		let Some(bytes) = self.bytes_at(row)? else {
			return Ok(None);
		};
		str::from_utf8(bytes)
			.map(Some)
			.map_err(|_| malformed(format!("extern-c column {} cell {row} is not utf8", self.name())))
	}

	pub(crate) fn dictionary_id_at(&self, row: usize) -> Result<Option<DictionaryEntryId>, SdkError> {
		let bytes = self.row(row)?;
		if !self.rows.shape.is_defined(bytes, self.index) {
			return Ok(None);
		}
		Ok(Some(self.rows.shape.get_dictionary_id(bytes, self.index)))
	}
}

fn is_dynamic(field_type: &ValueType) -> bool {
	matches!(field_type, ValueType::Utf8 | ValueType::Blob | ValueType::Any | ValueType::Digest { .. })
}

fn dynamic_ref(row: &[u8], at: usize) -> (usize, usize) {
	let offset = u32::from_le_bytes([row[at], row[at + 1], row[at + 2], row[at + 3]]) as usize;
	let len = u32::from_le_bytes([row[at + 4], row[at + 5], row[at + 6], row[at + 7]]) as usize;
	(offset, len)
}

/// # Safety
///
/// `buf` must be a host-produced descriptor: either empty, or `buf.ptr` valid for `buf.len`
/// initialized bytes that stay live as long as `buf` itself is borrowed.
pub(crate) unsafe fn read_buffer(buf: &ExternCBuffer) -> &[u8] {
	if buf.ptr.is_null() || buf.len == 0 {
		&[]
	} else {
		// SAFETY: the branch above rules out a null pointer and a zero length; the caller's contract
		// makes the remaining `buf.len` bytes initialized and live for `'a`.
		unsafe { slice::from_raw_parts(buf.ptr, buf.len) }
	}
}

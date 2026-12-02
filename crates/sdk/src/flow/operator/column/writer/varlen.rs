// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	common::extern_c::binding::builder::{ColumnBuilder, CommittedColumn},
	error::SdkError,
};

pub(crate) struct VarLenWriter<'a> {
	inner: ColumnBuilder<'a>,
	data: *mut u8,
	offsets: *mut u64,
	pub(crate) item_cursor: usize,
	byte_cursor: usize,
	data_capacity: usize,
	item_capacity: usize,
	defined: Option<Vec<bool>>,
}

impl<'a> VarLenWriter<'a> {
	pub(crate) fn new(inner: ColumnBuilder<'a>, capacity: usize, expected_bytes: usize) -> Result<Self, SdkError> {
		let initial = expected_bytes.max(capacity);
		if initial > 0 {
			inner.grow(initial)?;
		}
		let data = inner.data_ptr();
		let offsets = inner.offsets_ptr();
		// SAFETY: Utf8, Blob and DictionaryId are var-len type codes, so `offsets` is non-null, fetched after
		// the last grow, and the acquire reserved `capacity + 1` aligned `u64` slots; this writes slot 0.
		unsafe {
			core::ptr::write(offsets, 0u64);
		}
		Ok(Self {
			inner,
			data,
			offsets,
			item_cursor: 0,
			byte_cursor: 0,
			data_capacity: capacity + initial,
			item_capacity: capacity + initial,
			defined: None,
		})
	}

	#[inline]
	fn ensure_capacity(&mut self, need: usize) -> Result<(), SdkError> {
		let byte_short = (self.byte_cursor + need).saturating_sub(self.data_capacity);
		if byte_short == 0 && self.item_cursor < self.item_capacity {
			return Ok(());
		}
		let extra = byte_short.max(self.data_capacity).max(self.item_capacity).max(64);
		self.inner.grow(extra)?;
		self.data = self.inner.data_ptr();
		self.offsets = self.inner.offsets_ptr();
		self.data_capacity += extra;
		self.item_capacity += extra;
		Ok(())
	}

	#[inline]
	pub(crate) fn push_bytes(&mut self, bytes: &[u8]) -> Result<(), SdkError> {
		self.ensure_capacity(bytes.len())?;
		// SAFETY: `self.data` and `self.offsets` were fetched after the last grow, and `ensure_capacity`
		// kept `byte_cursor + bytes.len()` within the data bytes and `item_cursor` below the offset slots
		// the acquire and every grow reserved, so the copy and the slot at `item_cursor + 1` are in bounds;
		// `bytes` is a distinct live slice.
		unsafe {
			if !bytes.is_empty() {
				core::ptr::copy_nonoverlapping(
					bytes.as_ptr(),
					self.data.add(self.byte_cursor),
					bytes.len(),
				);
			}
			self.byte_cursor += bytes.len();
			core::ptr::write(self.offsets.add(self.item_cursor + 1), self.byte_cursor as u64);
		}
		if let Some(d) = self.defined.as_mut() {
			d.push(true);
		}
		self.item_cursor += 1;
		Ok(())
	}

	pub(crate) fn push_undefined(&mut self, bytes: &[u8]) -> Result<(), SdkError> {
		self.push_bytes(bytes)?;
		let cursor = self.item_cursor;
		let defined = self.defined.get_or_insert_with(|| vec![true; cursor]);
		defined[cursor - 1] = false;
		Ok(())
	}

	pub(crate) fn push_none(&mut self) -> Result<(), SdkError> {
		self.ensure_capacity(0)?;
		// SAFETY: `self.offsets` is non-null for this var-len builder and was fetched after the last grow,
		// and `ensure_capacity` kept `item_cursor` below the offset slots the acquire and every grow
		// reserved, so the slot at `item_cursor + 1` is in bounds.
		unsafe {
			core::ptr::write(self.offsets.add(self.item_cursor + 1), self.byte_cursor as u64);
		}
		let d = self.defined.get_or_insert_with(|| vec![true; self.item_cursor]);
		d.push(false);
		self.item_cursor += 1;
		Ok(())
	}

	pub(crate) fn finish(self) -> Result<CommittedColumn, SdkError> {
		if let Some(d) = &self.defined {
			self.inner.set_defined(d);
		}
		self.inner.commit(self.item_cursor)
	}
}

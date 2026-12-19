// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use core::{ffi::c_void, marker::PhantomData, ptr};

use reifydb_value::value::{datetime::DateTime, row_number::RowNumber};

use crate::{
	common::extern_c::wire::callbacks::builder::{BuilderCallbacks, EmitDiffKind, RowArenaHandle},
	error::SdkError,
	flow::operator::context::check::check_emit_count,
};

pub struct EmittedRows<'r> {
	pub rows: &'r [&'r [u8]],
	pub row_numbers: &'r [RowNumber],
	pub times: &'r [DateTime],
}

pub struct RowEmitter<'a> {
	ctx: *mut c_void,
	callbacks: BuilderCallbacks,
	target: u32,
	_phantom: PhantomData<&'a mut ()>,
}

impl<'a> RowEmitter<'a> {
	pub fn new(ctx: *mut c_void, callbacks: BuilderCallbacks, target: u32) -> Self {
		assert!(!ctx.is_null(), "context pointer must not be null");
		Self {
			ctx,
			callbacks,
			target,
			_phantom: PhantomData,
		}
	}

	fn commit(&mut self, rows: &[&[u8]]) -> Result<*mut RowArenaHandle, SdkError> {
		let bytes: usize = rows.iter().map(|row| row.len()).sum();
		// SAFETY: `self.callbacks` was copied out of the context borrowed for `'a`, so the table is live;
		// `acquire` accepts any row and byte count and signals failure by returning null, checked below.
		let handle = unsafe { (self.callbacks.acquire)(self.ctx, rows.len(), bytes) };
		if handle.is_null() {
			return Err(SdkError::Other(format!(
				"row arena acquire failed for {} rows of {bytes} bytes",
				rows.len()
			)));
		}
		// SAFETY: `handle` is the live arena `acquire` just returned; the host sized its data block to
		// exactly `bytes` bytes and its offsets block to `rows.len() + 1` u64 slots.
		let (data, offsets) =
			unsafe { ((self.callbacks.data_ptr)(handle), (self.callbacks.offsets_ptr)(handle)) };
		let mut at = 0usize;
		for (index, row) in rows.iter().enumerate() {
			// SAFETY: `at + row.len()` never exceeds `bytes`, the sum of every row length, so each copy
			// lands inside the data block; `index < rows.len()` keeps the offsets store inside its block.
			unsafe {
				offsets.add(index).write(at as u64);
				ptr::copy_nonoverlapping(row.as_ptr(), data.add(at), row.len());
			}
			at += row.len();
		}
		// SAFETY: the offsets block holds `rows.len() + 1` slots, so the closing store is in bounds.
		unsafe { offsets.add(rows.len()).write(at as u64) };
		// SAFETY: `handle` is the live, uncommitted arena acquired above.
		let code = unsafe { (self.callbacks.commit)(handle, rows.len()) };
		if code != 0 {
			return Err(SdkError::Other(format!("row arena commit failed: {code}")));
		}
		Ok(handle)
	}

	pub fn emit(
		&mut self,
		kind: EmitDiffKind,
		pre: Option<EmittedRows<'_>>,
		post: Option<EmittedRows<'_>>,
	) -> Result<(), SdkError> {
		let pre = self.side(pre)?;
		let post = self.side(post)?;
		// SAFETY: `self.callbacks` was copied out of the context borrowed for `'a`, so the table is live;
		// every array argument is the base of one of the local vectors, passed with its own length, or
		// null with a zero length.
		let code = unsafe {
			(self.callbacks.emit_diff)(
				kind,
				self.target,
				pre.handle,
				base(&pre.row_numbers),
				base(&pre.times),
				pre.row_numbers.len(),
				post.handle,
				base(&post.row_numbers),
				base(&post.times),
				post.row_numbers.len(),
			)
		};
		if code != 0 {
			return Err(SdkError::Other(format!("emit_diff failed: {code}")));
		}
		Ok(())
	}

	fn side(&mut self, rows: Option<EmittedRows<'_>>) -> Result<Side, SdkError> {
		let Some(rows) = rows else {
			return Ok(Side {
				handle: ptr::null_mut(),
				row_numbers: Vec::new(),
				times: Vec::new(),
			});
		};
		check_emit_count(rows.rows.len(), rows.row_numbers.len())?;
		check_emit_count(rows.rows.len(), rows.times.len())?;
		Ok(Side {
			handle: self.commit(rows.rows)?,
			row_numbers: rows.row_numbers.iter().map(|row_number| row_number.0).collect(),
			times: rows.times.iter().map(DateTime::to_nanos).collect(),
		})
	}
}

struct Side {
	handle: *mut RowArenaHandle,
	row_numbers: Vec<u64>,
	times: Vec<i64>,
}

fn base<T>(values: &[T]) -> *const T {
	if values.is_empty() {
		ptr::null()
	} else {
		values.as_ptr()
	}
}

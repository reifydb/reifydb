// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice, str, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::FieldRef;
use reifydb_codec::tag::ValueKind;
use reifydb_core::value::{batch::batch, column::factory::rename};
use reifydb_sdk::common::extern_c::wire::{
	callbacks::builder::ColumnBufferHandle,
	status::{EXTERN_C_ERROR_INTERNAL, EXTERN_C_ERROR_NULL_PTR},
};
use reifydb_value::{
	error::ValueError,
	value::{
		container::temporal_array::datetime_array,
		datetime::DateTime,
		system_columns::{SystemColumn, stamp_system_columns},
	},
};

use crate::callbacks::extern_c::builder::{BuilderSlot, Handle, RegistryInner};

pub(crate) fn row_numbers_of<'a>(ptr: *const u64, len: usize) -> Result<&'a [u64], i32> {
	if len == 0 {
		return Ok(&[]);
	}
	if ptr.is_null() {
		return Err(EXTERN_C_ERROR_NULL_PTR);
	}
	// SAFETY: `ptr` is non-null and the caller of `host_builder_emit_diff` guarantees `len` initialized elements.
	Ok(unsafe { slice::from_raw_parts(ptr, len) })
}

pub(crate) fn assemble_columns_opt(
	inner: &mut RegistryInner,
	ptrs: ColumnsPtrs,
	row_count: usize,
	row_numbers_ptr: *const u64,
	row_numbers_len: usize,
	times_ptr: *const i64,
	times_len: usize,
	now: DateTime,
) -> Result<Option<RecordBatch>, i32> {
	if ptrs.count == 0 {
		return Ok(None);
	}
	assemble_columns(inner, ptrs, row_count, row_numbers_ptr, row_numbers_len, times_ptr, times_len, now).map(Some)
}

pub(crate) struct ColumnsPtrs {
	pub(crate) handles: *const *mut ColumnBufferHandle,
	pub(crate) names: *const *const u8,
	pub(crate) name_lens: *const usize,
	pub(crate) count: usize,
}

fn assemble_columns(
	inner: &mut RegistryInner,
	ptrs: ColumnsPtrs,
	row_count: usize,
	row_numbers_ptr: *const u64,
	row_numbers_len: usize,
	times_ptr: *const i64,
	times_len: usize,
	now: DateTime,
) -> Result<RecordBatch, i32> {
	let ColumnsPtrs {
		handles: handles_ptr,
		names: name_ptrs,
		name_lens,
		count,
	} = ptrs;
	if handles_ptr.is_null() || name_ptrs.is_null() || name_lens.is_null() {
		return Err(EXTERN_C_ERROR_NULL_PTR);
	}
	if row_numbers_len != row_count {
		return Err(EXTERN_C_ERROR_INTERNAL);
	}
	if row_count > 0 && row_numbers_ptr.is_null() {
		return Err(EXTERN_C_ERROR_NULL_PTR);
	}
	if times_len != row_count {
		return Err(EXTERN_C_ERROR_INTERNAL);
	}
	if row_count > 0 && times_ptr.is_null() {
		return Err(EXTERN_C_ERROR_NULL_PTR);
	}
	// SAFETY: all three are non-null here and the caller guarantees `count` initialized elements.
	let handles = unsafe { slice::from_raw_parts(handles_ptr, count) };
	let names = unsafe { slice::from_raw_parts(name_ptrs, count) };
	let lens = unsafe { slice::from_raw_parts(name_lens, count) };

	let mut cols: Vec<(FieldRef, ArrayRef)> = Vec::with_capacity(count);
	for i in 0..count {
		let h = Handle::decode(handles[i]);
		let slot = inner.slots.remove(&h.id).ok_or(EXTERN_C_ERROR_INTERNAL)?;
		let committed = match slot {
			BuilderSlot::Committed(c) => c,
			BuilderSlot::Active(a) => {
				inner.slots.insert(h.id, BuilderSlot::Active(a));
				return Err(EXTERN_C_ERROR_INTERNAL);
			}
		};
		let name_bytes = if names[i].is_null() || lens[i] == 0 {
			""
		} else {
			// SAFETY: names[i] is non-null and readable for lens[i] bytes per the caller.
			let s = unsafe { slice::from_raw_parts(names[i], lens[i]) };
			str::from_utf8(s).unwrap_or("")
		};
		cols.push(rename(committed.buffer, name_bytes));
	}

	let out = batch(cols).map_err(|err| inner.stash_failure(err))?;
	let mut stamps: Vec<(SystemColumn, ArrayRef)> = Vec::new();
	if row_count > 0 {
		// SAFETY: row_count > 0 passed the null check and row_numbers_len was verified equal to it.
		let raw = unsafe { slice::from_raw_parts(row_numbers_ptr, row_count) };
		stamps.push((SystemColumn::RowNumbers, Arc::new(UInt64Array::from(raw.to_vec()))));
	}
	for column in [SystemColumn::CreatedAt, SystemColumn::UpdatedAt] {
		stamps.push((column, Arc::new(datetime_array(vec![now; row_count]))));
	}
	let times: &[i64] = if row_count == 0 {
		&[]
	} else {
		// SAFETY: row_count > 0 passed the null check and times_len was verified equal to it.
		unsafe { slice::from_raw_parts(times_ptr, row_count) }
	};
	stamps.push((SystemColumn::Time, Arc::new(datetime_array(times.iter().copied().map(DateTime::from_nanos)))));
	stamp_system_columns(out, stamps).map_err(|err| inner.stash_failure(err))
}

pub(crate) fn elem_size_for(type_code: ValueKind) -> usize {
	match type_code {
		ValueKind::Bool => 1,
		ValueKind::Float32 | ValueKind::Int32 | ValueKind::Uint32 | ValueKind::Date => 4,
		ValueKind::Int8 | ValueKind::Uint8 | ValueKind::Enum => 1,
		ValueKind::Int16 | ValueKind::Uint16 => 2,
		ValueKind::Float64 | ValueKind::Int64 | ValueKind::Uint64 | ValueKind::DateTime | ValueKind::Time => 8,
		ValueKind::Int128 | ValueKind::Uint128 => 16,
		ValueKind::Duration => 16,
		ValueKind::IdentityId | ValueKind::Uuid4 | ValueKind::Uuid7 => 16,
		ValueKind::Utf8 | ValueKind::Blob => 1,
		ValueKind::DictionaryId => 16,
		ValueKind::Any => 1,
		ValueKind::Decimal
		| ValueKind::None
		| ValueKind::Type
		| ValueKind::List
		| ValueKind::Record
		| ValueKind::Tuple
		| ValueKind::Digest => 1,
	}
}

pub(crate) fn is_var_len(type_code: ValueKind) -> bool {
	matches!(type_code, ValueKind::Utf8 | ValueKind::Blob | ValueKind::Any | ValueKind::DictionaryId)
}

#[derive(Debug, PartialEq)]
pub(crate) enum BuilderFailure {
	Code(i32),
	Engine(ValueError),
}

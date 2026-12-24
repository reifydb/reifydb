// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, ops::Bound, ptr, slice::from_raw_parts};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow},
};
use reifydb_model::{
	actors::pending::PendingWrite,
	common::OperatorClass,
	delta::RemoveVisibility,
	key::operator::state::{GroupStateKey, group::GroupId},
	state::batch::StateBatch,
};
use reifydb_sdk::{
	common::extern_c::wire::{
		buffer::ExternCBuffer,
		key_ref::ExternCKeyRef,
		status::{EXTERN_C_ERROR_ALLOC, EXTERN_C_ERROR_INTERNAL, EXTERN_C_ERROR_NULL_PTR, EXTERN_C_OK},
	},
	flow::operator::extern_c::wire::{
		context::ExternCContextRaw,
		iterators::ExternCStateIterator,
		state::{
			EXTERN_C_BATCH_OP_NONE, EXTERN_C_BATCH_OP_REMOVE, EXTERN_C_BATCH_OP_SET, ExternCBatchSlot,
			ExternCGroupId, ExternCStateEntry, ExternCStateSlice,
		},
	},
};
use reifydb_value::util::cowvec::CowVec;

use super::{
	context::{guest_class, stash_failure, target_host},
	marshal::{encoded_keys, write_buffer},
	state_iterator::{self, StateIteratorHandle},
};
use crate::procedure::callbacks::extern_c::memory::{host_alloc, host_free};

pub(crate) mod operator_queue;
pub(crate) mod range;
pub(crate) mod row_number;
pub(crate) mod timer;

const BOUND_UNBOUNDED: u8 = 0;
const BOUND_INCLUDED: u8 = 1;
const BOUND_EXCLUDED: u8 = 2;
const _: () = assert!(
	size_of::<ExternCGroupId>() == GroupId::WIDTH,
	"the wire group id must stay exactly as wide as GroupId, or the group array stride reads across elements"
);

#[repr(C)]
struct StateIteratorInternal {
	handle: StateIteratorHandle,
}

fn iterator_entries(entries: Vec<(GroupStateKey, EncodedPodRow)>) -> Vec<(GroupStateKey, EncodedBytes)> {
	entries.into_iter().map(|(key, row)| (key, row.bytes().clone())).collect()
}

#[cfg_attr(not(test), unsafe(no_mangle))]
pub(crate) extern "C" fn host_state_set(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	rows: *const ExternCStateEntry,
	rows_len: usize,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if rows_len > 0 && rows.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` and (for a non-zero `rows_len`) `rows` are null-checked above; the guest must pass back
	// the ExternCContextRaw the host handed it for this call and `rows` valid for reads of `rows_len`
	// ExternCStateEntry whose slices are null with length 0 or valid for their own `len` (discharging
	// slice_bytes). Every row is decoded and class-checked before anything reaches the host.
	unsafe {
		let ctx_handle = &mut *ctx;
		let class = guest_class(ctx_handle);
		let Some(host) = target_host(ctx_handle, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};

		let rows = if rows_len == 0 {
			&[]
		} else {
			from_raw_parts(rows, rows_len)
		};

		let mut decoded = Vec::with_capacity(rows.len());
		for row in rows {
			let (Some(key), Some(value)) = (slice_bytes(row.key), slice_bytes(row.value)) else {
				return EXTERN_C_ERROR_NULL_PTR;
			};
			let Some(key) = GroupStateKey::from_class_framed(class, EncodedKey::new(key)) else {
				return EXTERN_C_ERROR_INTERNAL;
			};
			decoded.push((key, EncodedPodRow::from(slice_row(value))));
		}

		match host.state_set(decoded) {
			Ok(_) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

#[cfg_attr(not(test), unsafe(no_mangle))]
pub(crate) extern "C" fn host_state_remove(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	keys: *const ExternCKeyRef,
	keys_len: usize,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if keys_len > 0 && keys.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` and (for a non-zero `keys_len`) `keys` are null-checked above; the guest must pass back
	// the ExternCContextRaw the host handed it for this call and `keys` valid for reads of `keys_len`
	// ExternCKeyRef whose non-empty entries are valid for their own `len`; the key bytes are copied out here.
	unsafe {
		let ctx_handle = &mut *ctx;
		let class = guest_class(ctx_handle);
		let Some(host) = target_host(ctx_handle, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};

		let key_refs = if keys_len == 0 {
			&[]
		} else {
			from_raw_parts(keys, keys_len)
		};

		let encoded_keys = match class_framed_keys(class, key_refs) {
			Ok(keys) => keys,
			Err(code) => return code,
		};

		match host.state_remove(&encoded_keys) {
			Ok(_) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

unsafe fn class_framed_keys(class: OperatorClass, key_refs: &[ExternCKeyRef]) -> Result<Vec<GroupStateKey>, i32> {
	let mut keys = Vec::with_capacity(key_refs.len());
	for key_ref in key_refs {
		if key_ref.len > 0 && key_ref.ptr.is_null() {
			return Err(EXTERN_C_ERROR_NULL_PTR);
		}
		let bytes = if key_ref.len == 0 {
			Vec::new()
		} else {
			// SAFETY: callers pass guest key refs whose non-empty entries are valid for reads of their own
			// `len`; `ptr` is non-null on this path and the bytes are copied out here.
			unsafe { from_raw_parts(key_ref.ptr, key_ref.len) }.to_vec()
		};
		let Some(framed) = GroupStateKey::from_class_framed(class, EncodedKey::new(bytes)) else {
			return Err(EXTERN_C_ERROR_INTERNAL);
		};
		keys.push(framed);
	}
	Ok(keys)
}

unsafe fn slice_bytes(slice: ExternCStateSlice) -> Option<Vec<u8>> {
	if slice.len == 0 {
		return Some(Vec::new());
	}
	if slice.ptr.is_null() {
		return None;
	}
	// SAFETY: callers pass a guest slice that is null with length 0 or valid for reads of `slice.len` bytes;
	// `slice.len` is non-zero and `slice.ptr` non-null on this path, and the bytes are copied out here.
	Some(unsafe { from_raw_parts(slice.ptr, slice.len) }.to_vec())
}

fn slice_row(bytes: Vec<u8>) -> EncodedBytes {
	EncodedBytes(CowVec::new(bytes))
}

#[cfg_attr(not(test), unsafe(no_mangle))]
pub(crate) extern "C" fn host_state_batch_read(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	keys: *const ExternCKeyRef,
	keys_len: usize,
	rows_out: *mut ExternCBuffer,
	present_out: *mut u8,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if keys_len > 0 && (keys.is_null() || rows_out.is_null() || present_out.is_null()) {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` and (for a non-zero `keys_len`) `keys`, `rows_out` and `present_out` are null-checked
	// above; the guest must pass back the ExternCContextRaw the host handed it for this call, `keys` valid for
	// reads of `keys_len` ExternCKeyRef whose non-empty entries are valid for their own `len` (discharging
	// encoded_keys), and `rows_out` / `present_out` valid and aligned for `keys_len` writes each. Every buffer
	// written is handed over to the guest on EXTERN_C_OK and freed here on any other status.
	unsafe {
		let ctx_handle = &mut *ctx;
		let class = guest_class(ctx_handle);
		let Some(host) = target_host(ctx_handle, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};

		let Some(raw) = encoded_keys(keys, keys_len) else {
			return EXTERN_C_ERROR_NULL_PTR;
		};
		let mut framed = Vec::with_capacity(raw.len());
		for key in raw {
			let Some(key) = GroupStateKey::from_class_framed(class, key) else {
				return EXTERN_C_ERROR_INTERNAL;
			};
			framed.push(key);
		}

		let batch = match host.state_batch(framed) {
			Ok(batch) => batch,
			Err(err) => return stash_failure(&*ctx, err),
		};
		for slot in 0..batch.len() {
			let row_out = rows_out.add(slot);
			*row_out = ExternCBuffer::empty();
			*present_out.add(slot) = 0;
			let Some(row) = batch.value(slot) else {
				continue;
			};
			let status = write_buffer(row_out, row.bytes().as_ref());
			if status != EXTERN_C_OK {
				free_rows(rows_out, present_out, slot);
				return status;
			}
			*present_out.add(slot) = 1;
		}
		EXTERN_C_OK
	}
}

pub(crate) unsafe fn free_rows(rows: *mut ExternCBuffer, present: *mut u8, count: usize) {
	for slot in 0..count {
		// SAFETY: callers pass `rows` and `present` valid for `count` reads and writes, with every present row
		// owning a host-allocated buffer of its `len`; `slot` is below `count`.
		unsafe {
			let row = &mut *rows.add(slot);
			if *present.add(slot) != 0 && !row.ptr.is_null() {
				host_free(row.ptr as *mut u8, row.len);
			}
			*row = ExternCBuffer::empty();
			*present.add(slot) = 0;
		}
	}
}

#[cfg_attr(not(test), unsafe(no_mangle))]
pub(crate) extern "C" fn host_state_batch_write(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	slots: *const ExternCBatchSlot,
	slots_len: usize,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if slots_len > 0 && slots.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` and (for a non-zero `slots_len`) `slots` are null-checked above; the guest must pass back
	// the ExternCContextRaw the host handed it for this call and `slots` valid for reads of `slots_len`
	// ExternCBatchSlot whose slices are null with length 0 or valid for their own `len` (discharging
	// slice_bytes). Every slot is decoded and class-checked before anything reaches the host.
	unsafe {
		let ctx_handle = &mut *ctx;
		let class = guest_class(ctx_handle);
		let Some(host) = target_host(ctx_handle, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};

		let slots = if slots_len == 0 {
			&[]
		} else {
			from_raw_parts(slots, slots_len)
		};
		let mut keys = Vec::with_capacity(slots.len());
		let mut values = Vec::with_capacity(slots.len());
		let mut ops = Vec::with_capacity(slots.len());
		for slot in slots {
			let (Some(key), Some(read), Some(value)) =
				(slice_bytes(slot.key), slice_bytes(slot.read), slice_bytes(slot.value))
			else {
				return EXTERN_C_ERROR_NULL_PTR;
			};
			let Some(key) = GroupStateKey::from_class_framed(class, EncodedKey::new(key)) else {
				return EXTERN_C_ERROR_INTERNAL;
			};
			let op = match slot.op {
				EXTERN_C_BATCH_OP_NONE => None,
				EXTERN_C_BATCH_OP_SET => Some(PendingWrite::Set(slice_row(value))),
				EXTERN_C_BATCH_OP_REMOVE => Some(PendingWrite::Remove {
					announce: RemoveVisibility::Silent,
				}),
				_ => return EXTERN_C_ERROR_INTERNAL,
			};
			keys.push(key);
			values.push((slot.read_present != 0).then(|| EncodedPodRow::from(slice_row(read))));
			ops.push(op);
		}

		let Ok(batch) = StateBatch::from_parts(keys, values, ops) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		match host.state_write_batch(batch) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

#[cfg_attr(not(test), unsafe(no_mangle))]
pub(crate) extern "C" fn host_state_get(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	keys: *const ExternCKeyRef,
	keys_len: usize,
	iterator_out: *mut *mut ExternCStateIterator,
) -> i32 {
	if ctx.is_null() || iterator_out.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if keys_len > 0 && keys.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx`, `iterator_out` and (for a non-zero `keys_len`) `keys` are null-checked above; the
	// guest must pass back the ExternCContextRaw the host handed it for this call, `keys` valid for reads of
	// `keys_len` ExternCKeyRef whose non-empty entries are valid for their own `len`, and an
	// `iterator_out` valid for one pointer write; the handle is freed via state.iterator_free.
	unsafe {
		let ctx_handle = &mut *ctx;
		let class = guest_class(ctx_handle);
		let Some(host) = target_host(ctx_handle, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};

		let key_refs = if keys_len == 0 {
			&[]
		} else {
			from_raw_parts(keys, keys_len)
		};

		let encoded_keys = match class_framed_keys(class, key_refs) {
			Ok(keys) => keys,
			Err(code) => return code,
		};

		match host.state_get(&encoded_keys) {
			Ok(answers) => {
				let entries = encoded_keys
					.into_iter()
					.zip(answers)
					.filter_map(|(key, row)| row.map(|row| (key, row)))
					.collect();
				let handle = state_iterator::create_iterator(iterator_entries(entries));

				let iter_ptr = host_alloc(mem::size_of::<StateIteratorInternal>())
					as *mut StateIteratorInternal;
				if iter_ptr.is_null() {
					state_iterator::free_iterator(handle);
					return EXTERN_C_ERROR_ALLOC;
				}

				ptr::write(
					iter_ptr,
					StateIteratorInternal {
						handle,
					},
				);

				*iterator_out = iter_ptr as *mut ExternCStateIterator;
				EXTERN_C_OK
			}
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

fn host_group(group: ExternCGroupId) -> GroupId {
	GroupId::from_bytes(group.bytes)
}

/// # Safety
/// `ptr` must be null, or valid for reads of `len` bytes.
unsafe fn suffix_bound(ptr: *const u8, len: usize, bound_type: u8) -> Option<Bound<Vec<u8>>> {
	let suffix = || match len {
		0 => Some(Vec::new()),
		// SAFETY: forwards this function's own contract; `len` is non-zero here, so a null `ptr`
		// cannot be valid and is refused rather than read.
		_ if !ptr.is_null() => Some(unsafe { from_raw_parts(ptr, len) }.to_vec()),
		_ => None,
	};
	match bound_type {
		BOUND_UNBOUNDED => Some(Bound::Unbounded),
		BOUND_INCLUDED => suffix().map(Bound::Included),
		BOUND_EXCLUDED => suffix().map(Bound::Excluded),
		_ => None,
	}
}

#[cfg(test)]
mod tests;

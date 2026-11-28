// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, ops::Bound, ptr, slice::from_raw_parts};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow},
};
use reifydb_core::{
	actors::pending::PendingWrite,
	common::OperatorClass,
	delta::RemoveVisibility,
	key::operator::state::{GroupId, GroupStateKey, GroupStateRange, KeyspaceId, KeyspaceMask, guest_may_address},
	state::{
		batch::StateBatch,
		timer::{TimerKind, TimerMove},
	},
};
use reifydb_sdk::{
	common::extern_c::wire::{
		buffer::ExternCBuffer,
		key_ref::ExternCKeyRef,
		status::{
			EXTERN_C_END_OF_ITERATION, EXTERN_C_ERROR_ALLOC, EXTERN_C_ERROR_INTERNAL,
			EXTERN_C_ERROR_NULL_PTR, EXTERN_C_OK,
		},
	},
	flow::operator::extern_c::wire::{
		context::ExternCContextRaw,
		iterators::ExternCStateIterator,
		state::{
			EXTERN_C_BATCH_OP_NONE, EXTERN_C_BATCH_OP_REMOVE, EXTERN_C_BATCH_OP_SET, ExternCBatchSlot,
			ExternCGroupId, ExternCStateEntry, ExternCStateSlice, ExternCTimerMove,
		},
	},
};
use reifydb_value::{
	util::cowvec::CowVec,
	value::{datetime::DateTime, row_number::RowNumber},
};

use super::{
	context::{get_host_mut, guest_class, stash_failure},
	marshal::{encoded_keys, write_buffer},
	state_iterator::{self, StateIteratorHandle},
};
use crate::procedure::callbacks::extern_c::memory::{host_alloc, host_free};

#[repr(C)]
struct StateIteratorInternal {
	handle: StateIteratorHandle,
}

fn iterator_entries(entries: Vec<(GroupStateKey, EncodedPodRow)>) -> Vec<(GroupStateKey, EncodedBytes)> {
	entries.into_iter().map(|(key, row)| (key, row.bytes().clone())).collect()
}

#[cfg_attr(not(test), unsafe(no_mangle))]
pub(super) extern "C" fn host_state_set(
	_operator_id: u64,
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
		let host = get_host_mut(ctx_handle);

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
pub(super) extern "C" fn host_state_remove(
	_operator_id: u64,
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
		let host = get_host_mut(ctx_handle);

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
pub(super) extern "C" fn host_state_batch_read(
	_operator_id: u64,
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
		let host = get_host_mut(ctx_handle);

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

pub(super) unsafe fn free_rows(rows: *mut ExternCBuffer, present: *mut u8, count: usize) {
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
pub(super) extern "C" fn host_state_batch_write(
	_operator_id: u64,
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
		let host = get_host_mut(ctx_handle);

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

const BOUND_UNBOUNDED: u8 = 0;
const BOUND_INCLUDED: u8 = 1;
const BOUND_EXCLUDED: u8 = 2;

#[cfg_attr(not(test), unsafe(no_mangle))]
pub(super) extern "C" fn host_state_get(
	_operator_id: u64,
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
		let host = get_host_mut(ctx_handle);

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

const _: () = assert!(
	size_of::<ExternCGroupId>() == GroupId::WIDTH,
	"the wire group id must stay exactly as wide as GroupId, or the group array stride reads across elements"
);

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

#[cfg_attr(not(test), unsafe(no_mangle))]
pub(super) extern "C" fn host_state_range(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	group: ExternCGroupId,
	keyspace: u8,
	start_ptr: *const u8,
	start_len: usize,
	start_bound_type: u8,
	end_ptr: *const u8,
	end_len: usize,
	end_bound_type: u8,
	limit: usize,
	iterator_out: *mut *mut ExternCStateIterator,
) -> i32 {
	if ctx.is_null() || iterator_out.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` and `iterator_out` are null-checked above, and each bound pointer is read only by
	// suffix_bound, which null-checks it on the arm that reads it; the guest must pass back the
	// ExternCContextRaw the host handed it for this call, bound pointers valid for their stated lengths,
	// and an `iterator_out` valid for one pointer write; the handle is freed via state.iterator_free.
	unsafe {
		let ctx_handle = &mut *ctx;
		let keyspace = KeyspaceId(keyspace);
		if !guest_may_address(guest_class(ctx_handle), keyspace) {
			return EXTERN_C_ERROR_INTERNAL;
		}
		let host = get_host_mut(ctx_handle);

		let Some(start_bound) = suffix_bound(start_ptr, start_len, start_bound_type) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		let Some(end_bound) = suffix_bound(end_ptr, end_len, end_bound_type) else {
			return EXTERN_C_ERROR_INTERNAL;
		};

		let range = GroupStateRange::Keyspace {
			group: host_group(group),
			keyspace,
			start: start_bound,
			end: end_bound,
		};
		let result = host.state_range_limited(range, (limit != usize::MAX).then_some(limit));

		match result {
			Ok(entries) => {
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

#[allow(clippy::too_many_arguments)]
pub(super) extern "C" fn host_state_sweep(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	groups: *const ExternCGroupId,
	groups_len: usize,
	limit: usize,
	keyspaces: u64,
	complete_out: *mut u8,
	iterator_out: *mut *mut ExternCStateIterator,
) -> i32 {
	if ctx.is_null() || complete_out.is_null() || iterator_out.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if groups_len > 0 && groups.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx`, `complete_out`, `iterator_out` and (for a non-zero `groups_len`) `groups` are null-checked
	// above; the guest must pass back the ExternCContextRaw the host handed it for this call, `groups` valid
	// and aligned for `groups_len` ExternCGroupId reads, and `complete_out` and `iterator_out` valid for one
	// write each; the handle is freed via state.iterator_free.
	unsafe {
		let ctx_handle = &mut *ctx;
		let class = guest_class(ctx_handle);
		let mask = KeyspaceMask::from_bits(keyspaces);
		let held = mask.held();
		if KeyspaceMask::of(held.iter().copied()) != mask
			|| held.iter().any(|keyspace| !guest_may_address(class, *keyspace))
		{
			return EXTERN_C_ERROR_INTERNAL;
		}
		let host = get_host_mut(ctx_handle);
		let group_ids: Vec<GroupId> = (0..groups_len).map(|index| host_group(*groups.add(index))).collect();

		match host.group_sweep(&group_ids, limit, mask) {
			Ok(sweep) => {
				let handle = state_iterator::create_iterator(iterator_entries(sweep.rows));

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

				*complete_out = sweep.complete as u8;
				*iterator_out = iter_ptr as *mut ExternCStateIterator;
				EXTERN_C_OK
			}
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

#[cfg_attr(not(test), unsafe(no_mangle))]
pub(super) extern "C" fn host_state_iterator_next(
	iterator: *mut ExternCStateIterator,
	out: *mut ExternCStateEntry,
	cap: usize,
	out_len: *mut usize,
) -> i32 {
	if iterator.is_null() || out.is_null() || out_len.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: null-checked above, and the caller must pass an iterator this host handed out as a
	// live StateIteratorInternal, so the cast target is valid and correctly aligned.
	unsafe {
		let iter_internal = iterator as *mut StateIteratorInternal;
		let iter_handle = (*iter_internal).handle;

		match state_iterator::next_iterator_batch(iter_handle, cap) {
			Some((entries, len)) => {
				for i in 0..len {
					let (key, value) = &*entries.add(i);
					*out.add(i) = ExternCStateEntry {
						key: ExternCStateSlice {
							ptr: key.as_ptr(),
							len: key.len(),
						},
						value: ExternCStateSlice {
							ptr: value.as_ptr(),
							len: value.len(),
						},
					};
				}
				*out_len = len;
				if len == 0 {
					EXTERN_C_END_OF_ITERATION
				} else {
					EXTERN_C_OK
				}
			}
			None => EXTERN_C_ERROR_INTERNAL,
		}
	}
}

#[cfg_attr(not(test), unsafe(no_mangle))]
pub(super) extern "C" fn host_state_iterator_free(iterator: *mut ExternCStateIterator) {
	if iterator.is_null() {
		return;
	}

	// SAFETY: `iterator` is null-checked above and must be an unfreed handle this host handed out, so
	// it is a host_alloc block of exactly `size_of::<StateIteratorInternal>()` bytes at align 8 >=
	// align_of::<StateIteratorInternal>(), holding an initialised handle (discharges host_free).
	unsafe {
		let iter_internal = iterator as *mut StateIteratorInternal;

		let handle = (*iter_internal).handle;
		state_iterator::free_iterator(handle);

		host_free(iter_internal as *mut u8, mem::size_of::<StateIteratorInternal>());
	}
}

pub(super) extern "C" fn host_get_or_create_row_numbers(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	group: ExternCGroupId,
	keys: *const ExternCKeyRef,
	keys_len: usize,
	row_numbers_out: *mut u64,
	is_new_out: *mut u8,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if keys_len > 0 && (keys.is_null() || row_numbers_out.is_null() || is_new_out.is_null()) {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` is null-checked above, and for a non-zero `keys_len` so are `keys`,
	// `row_numbers_out` and `is_new_out`; the guest must pass back the ExternCContextRaw the host handed it
	// for this call, `keys` satisfying encoded_keys, and both out arrays valid and aligned for
	// `keys_len` writes - get_or_create_row_numbers returns exactly one result per key.
	unsafe {
		let host = get_host_mut(&mut *ctx);
		let Some(encoded_keys) = encoded_keys(keys, keys_len) else {
			return EXTERN_C_ERROR_NULL_PTR;
		};
		match host.get_or_create_row_numbers(host_group(group), &encoded_keys) {
			Ok(results) => {
				for (i, (row_number, is_new)) in results.iter().enumerate() {
					*row_numbers_out.add(i) = row_number.0;
					*is_new_out.add(i) = *is_new as u8;
				}
				EXTERN_C_OK
			}
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(super) extern "C" fn host_get_row_numbers(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	group: ExternCGroupId,
	keys: *const ExternCKeyRef,
	keys_len: usize,
	row_numbers_out: *mut u64,
	present_out: *mut u8,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if keys_len > 0 && (keys.is_null() || row_numbers_out.is_null() || present_out.is_null()) {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` is null-checked above, and for a non-zero `keys_len` so are `keys`,
	// `row_numbers_out` and `present_out`; the guest must pass back the ExternCContextRaw the host handed it
	// for this call, `keys` satisfying encoded_keys, and both out arrays valid and aligned for
	// `keys_len` writes - get_row_numbers returns exactly one result per key.
	unsafe {
		let host = get_host_mut(&mut *ctx);
		let Some(encoded_keys) = encoded_keys(keys, keys_len) else {
			return EXTERN_C_ERROR_NULL_PTR;
		};
		match host.get_row_numbers(host_group(group), &encoded_keys) {
			Ok(results) => {
				for (i, row_number) in results.iter().enumerate() {
					*row_numbers_out.add(i) = row_number.map_or(0, |row_number| row_number.0);
					*present_out.add(i) = row_number.is_some() as u8;
				}
				EXTERN_C_OK
			}
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(super) extern "C" fn host_remove_row_number(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	group: ExternCGroupId,
	keys: *const ExternCKeyRef,
	keys_len: usize,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if keys_len > 0 && keys.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` and (for a non-zero `keys_len`) `keys` are null-checked above; the guest must pass back the
	// ExternCContextRaw the host handed it for this call and `keys` satisfying encoded_keys. Every key is checked
	// before anything reaches the host.
	unsafe {
		let host = get_host_mut(&mut *ctx);
		let Some(encoded_keys) = encoded_keys(keys, keys_len) else {
			return EXTERN_C_ERROR_NULL_PTR;
		};
		if encoded_keys.iter().any(|key| key.is_empty()) {
			return EXTERN_C_ERROR_INTERNAL;
		}
		match host.remove_row_number(host_group(group), &encoded_keys) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(super) extern "C" fn host_remove_row_number_for_group(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	groups: *const ExternCGroupId,
	groups_len: usize,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if groups_len > 0 && groups.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` and (for a non-zero `groups_len`) `groups` are null-checked above; the guest must pass back
	// the ExternCContextRaw the host handed it for this call and `groups` valid and aligned for `groups_len`
	// ExternCGroupId reads.
	unsafe {
		let host = get_host_mut(&mut *ctx);
		let group_ids: Vec<GroupId> = (0..groups_len).map(|index| host_group(*groups.add(index))).collect();
		match host.remove_row_number_for_group(&group_ids) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(super) extern "C" fn host_mint_row_numbers(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	count: u64,
	first_out: *mut u64,
) -> i32 {
	if ctx.is_null() || first_out.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: null-checked above; `ctx` must be the context this host handed to the guest for the
	// duration of the call, and `first_out` must be valid for one aligned u64 write.
	unsafe {
		let host = get_host_mut(&mut *ctx);
		match host.mint_row_numbers(count as usize) {
			Ok(first) => {
				*first_out = first.0;
				EXTERN_C_OK
			}
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(super) extern "C" fn host_get_row_numbers_for_groups(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	groups: *const ExternCGroupId,
	groups_len: usize,
	row_numbers_out: *mut u64,
	present_out: *mut u8,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if groups_len > 0 && (groups.is_null() || row_numbers_out.is_null() || present_out.is_null()) {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` is null-checked above, and for a non-zero `groups_len` so are `groups`, `row_numbers_out`
	// and `present_out`; the guest must pass back the ExternCContextRaw the host handed it for this call,
	// `groups` valid for `groups_len` reads, and both out arrays valid and aligned for `groups_len` writes -
	// get_row_numbers_for_groups returns exactly one result per group.
	unsafe {
		let host = get_host_mut(&mut *ctx);
		let group_ids: Vec<GroupId> = (0..groups_len).map(|index| host_group(*groups.add(index))).collect();
		match host.get_row_numbers_for_groups(&group_ids) {
			Ok(results) => {
				for (i, row_number) in results.iter().enumerate() {
					*row_numbers_out.add(i) = row_number.map_or(0, |row_number| row_number.0);
					*present_out.add(i) = row_number.is_some() as u8;
				}
				EXTERN_C_OK
			}
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(super) extern "C" fn host_set_row_numbers_for_groups(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	groups: *const ExternCGroupId,
	row_numbers: *const u64,
	len: usize,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if len > 0 && (groups.is_null() || row_numbers.is_null()) {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` is null-checked above, and for a non-zero `len` so are `groups` and `row_numbers`; the
	// guest must pass back the ExternCContextRaw the host handed it for this call and both arrays valid and
	// aligned for `len` reads.
	unsafe {
		let host = get_host_mut(&mut *ctx);
		let rows: Vec<(GroupId, RowNumber)> = (0..len)
			.map(|index| (host_group(*groups.add(index)), RowNumber(*row_numbers.add(index))))
			.collect();
		match host.set_row_numbers_for_groups(&rows) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(super) extern "C" fn host_arm_timer(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	due_bits: u64,
	kind: u8,
	key: *const u8,
	key_len: usize,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if key_len > 0 && key.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	let Some(kind) = TimerKind::from_u8(kind).filter(|kind| *kind != TimerKind::ForgetPass) else {
		return EXTERN_C_ERROR_INTERNAL;
	};

	// SAFETY: `ctx` is null-checked above, as is `key` whenever `key_len` is non-zero; the guest must
	// pass back the ExternCContextRaw the host handed it for this call (discharging get_host_mut) and
	// a `key` valid for reads of `key_len` bytes, which the zero-length arm never touches.
	unsafe {
		let host = get_host_mut(&mut *ctx);
		let key = if key_len == 0 {
			EncodedKey::new(Vec::new())
		} else {
			EncodedKey::new(from_raw_parts(key, key_len))
		};
		match host.arm_timer(DateTime::from_order(due_bits), kind, &key) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(super) extern "C" fn host_rearm_timers(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	kind: u8,
	moves: *const ExternCTimerMove,
	moves_len: usize,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if moves_len > 0 && moves.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	let Some(kind) = TimerKind::from_u8(kind).filter(|kind| !kind.is_unique()) else {
		return EXTERN_C_ERROR_INTERNAL;
	};

	// SAFETY: `ctx` is null-checked above, as is `moves` whenever `moves_len` is non-zero; the guest must
	// pass back the ExternCContextRaw the host handed it for this call (discharging get_host_mut), `moves`
	// valid and aligned for `moves_len` reads, and each key valid for reads of its `len` bytes, which a
	// zero-length key never touches and a null pointer with a non-zero length is refused before reading.
	unsafe {
		let wire = if moves_len == 0 {
			&[][..]
		} else {
			from_raw_parts(moves, moves_len)
		};
		let mut timers = Vec::with_capacity(wire.len());
		for timer in wire {
			let key = if timer.key.len == 0 {
				EncodedKey::new(Vec::new())
			} else if timer.key.ptr.is_null() {
				return EXTERN_C_ERROR_NULL_PTR;
			} else {
				EncodedKey::new(from_raw_parts(timer.key.ptr, timer.key.len))
			};
			timers.push(TimerMove {
				key,
				before: (timer.before_present != 0).then(|| DateTime::from_order(timer.before)),
				after: (timer.after_present != 0).then(|| DateTime::from_order(timer.after)),
			});
		}
		let host = get_host_mut(&mut *ctx);
		match host.rearm_timers(kind, &timers) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(super) extern "C" fn host_forget_group_identities(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	groups: *const ExternCGroupId,
	groups_len: usize,
	limit: usize,
	removed_out: *mut usize,
	more_out: *mut u8,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if groups_len > 0 && (groups.is_null() || removed_out.is_null() || more_out.is_null()) {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` and (for a non-zero `groups_len`) `groups`, `removed_out` and `more_out` are null-checked
	// above; the guest must pass back the ExternCContextRaw the host handed it for this call, `groups` valid
	// and aligned for `groups_len` reads, and both out pointers valid and aligned for `groups_len` writes.
	unsafe {
		let host = get_host_mut(&mut *ctx);
		let group_ids: Vec<GroupId> = (0..groups_len).map(|index| host_group(*groups.add(index))).collect();
		match host.forget_group_identities(&group_ids, limit) {
			Ok(outcomes) => {
				for (index, outcome) in outcomes.iter().enumerate() {
					*removed_out.add(index) = outcome.removed.as_u64() as usize;
					*more_out.add(index) = outcome.more as u8;
				}
				EXTERN_C_OK
			}
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(super) extern "C" fn host_flow_watermark(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	bits_out: *mut u64,
	present_out: *mut u8,
) -> i32 {
	if ctx.is_null() || bits_out.is_null() || present_out.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: null-checked above; `ctx` must be the context this host handed to the guest for the
	// duration of the call, and the out pointers must be valid for writes.
	unsafe {
		let host = get_host_mut(&mut *ctx);
		match host.flow_watermark() {
			Ok(Some(flow_watermark)) => {
				*bits_out = flow_watermark.to_order();
				*present_out = 1;
				EXTERN_C_OK
			}
			Ok(None) => {
				*bits_out = 0;
				*present_out = 0;
				EXTERN_C_OK
			}
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(super) extern "C" fn host_disarm_timer(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	due_bits: u64,
	kind: u8,
	key: *const u8,
	key_len: usize,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if key_len > 0 && key.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	let Some(kind) = TimerKind::from_u8(kind).filter(|kind| *kind != TimerKind::ForgetPass) else {
		return EXTERN_C_ERROR_INTERNAL;
	};

	// SAFETY: `ctx` is null-checked above, as is `key` whenever `key_len` is non-zero; the guest must
	// pass back the ExternCContextRaw the host handed it for this call (discharging get_host_mut) and
	// a `key` valid for reads of `key_len` bytes, which the zero-length arm never touches.
	unsafe {
		let host = get_host_mut(&mut *ctx);
		let key = if key_len == 0 {
			EncodedKey::new(Vec::new())
		} else {
			EncodedKey::new(from_raw_parts(key, key_len))
		};
		match host.disarm_timer(DateTime::from_order(due_bits), kind, &key) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(super) extern "C" fn host_get_or_create_row_numbers_for_groups(
	_operator_id: u64,
	ctx: *mut ExternCContextRaw,
	groups: *const ExternCGroupId,
	groups_len: usize,
	row_numbers_out: *mut u64,
	is_new_out: *mut u8,
) -> i32 {
	if ctx.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if groups_len > 0 && (groups.is_null() || row_numbers_out.is_null() || is_new_out.is_null()) {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` is null-checked above, and for a non-zero `groups_len` so are `groups`,
	// `row_numbers_out` and `is_new_out`; the guest must pass back the ExternCContextRaw the host handed it
	// for this call, `groups` valid and aligned for `groups_len` ExternCGroupId reads, and both out arrays
	// valid and aligned for `groups_len` writes - get_or_create_row_numbers_for_groups returns exactly one
	// result per group.
	unsafe {
		let host = get_host_mut(&mut *ctx);
		let group_ids: Vec<GroupId> = (0..groups_len).map(|index| host_group(*groups.add(index))).collect();
		match host.get_or_create_row_numbers_for_groups(&group_ids) {
			Ok(results) => {
				for (index, (row_number, is_new)) in results.iter().enumerate() {
					*row_numbers_out.add(index) = row_number.0;
					*is_new_out.add(index) = *is_new as u8;
				}
				EXTERN_C_OK
			}
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

#[cfg(test)]
mod join_row_forget_guard_tests {
	use std::{
		cell::{Cell, RefCell},
		collections::HashMap,
		rc::Rc,
	};

	use reifydb_codec::{key::encoded::EncodedKeyRange, row::shape::RowShape};
	use reifydb_core::{
		common::{CommitVersion, OperatorClass, SourceVersion},
		interface::catalog::{
			config::ConfigKey, dictionary::Dictionary, flow::OperatorId, id::ViewId, storage::StorageId,
		},
		key::operator::{
			keyspace::{join::JoinRowMappingKey, suffix_width_of},
			state::{
				GroupId, GroupStateRange, KeyspaceId, KeyspaceMask, OperatorStateKey, inner_range,
				keyspace_inner_range, keyspace_inner_range_split,
			},
		},
		state::{
			batch::StateBatch,
			per_key,
			timer::{GroupSweep, StateStore, TimerMove, TimerStore},
		},
	};
	use reifydb_flow::txn::Resolve;
	use reifydb_flow_async::{
		operator::{
			host::HostContext,
			state::{forget_pass::IdentityForgetPass, forget_pass_outcome::ForgetPassOutcome},
		},
		transaction::{
			LookupAt,
			join_forget::{DueStart, JoinDueEntry, JoinDuePage},
		},
	};
	use reifydb_value::{
		error::ValueError,
		util::hash::Hash128,
		value::{
			Value,
			dictionary::{DictionaryEntryId, DictionaryId},
			partition::Partition,
			row_number::RowNumber,
			value_type::ValueType,
		},
	};

	use super::*;
	use crate::operator::callbacks::extern_c::{
		context::{ExternCHostContext, new_extern_c_context},
		create_host_callbacks,
	};

	/// Records whether a write reached the host at all; the guard has to reject before that, not after.
	struct RecordingHost {
		reached: Rc<Cell<bool>>,
		range: Rc<RefCell<Option<GroupStateRange>>>,
		row_shape_cache: HashMap<EncodedKey, RowShape>,
	}

	impl TimerStore for RecordingHost {
		fn rearm_timers(&mut self, _kind: TimerKind, _moves: &[TimerMove]) -> Result<(), ValueError> {
			Ok(())
		}

		fn arm_timer(&mut self, _due: DateTime, _kind: TimerKind, _key: &EncodedKey) -> Result<(), ValueError> {
			self.reached.set(true);
			Ok(())
		}

		fn disarm_timer(
			&mut self,
			_due: DateTime,
			_kind: TimerKind,
			_key: &EncodedKey,
		) -> Result<(), ValueError> {
			self.reached.set(true);
			Ok(())
		}

		fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError> {
			Ok(None)
		}
	}

	impl StateStore for RecordingHost {
		fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
			self.reached.set(true);
			Ok(vec![None; keys.len()])
		}

		fn state_page_inner(
			&mut self,
			_range: GroupStateRange,
			_limit: Option<usize>,
		) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
			Ok(Vec::new())
		}

		fn state_last(
			&mut self,
			_range: GroupStateRange,
		) -> Result<Option<(GroupStateKey, EncodedPodRow)>, ValueError> {
			Ok(None)
		}

		fn get_or_create_row_numbers(
			&mut self,
			_group: GroupId,
			_keys: &[EncodedKey],
		) -> Result<Vec<(RowNumber, bool)>, ValueError> {
			Ok(Vec::new())
		}

		fn get_or_create_row_numbers_for_groups(
			&mut self,
			_groups: &[GroupId],
		) -> Result<Vec<(RowNumber, bool)>, ValueError> {
			Ok(Vec::new())
		}

		fn mint_row_numbers(&mut self, _count: usize) -> Result<RowNumber, ValueError> {
			Ok(RowNumber(1))
		}

		fn get_row_numbers_for_groups(
			&mut self,
			_groups: &[GroupId],
		) -> Result<Vec<Option<RowNumber>>, ValueError> {
			Ok(Vec::new())
		}

		fn set_row_numbers_for_groups(&mut self, _rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
			self.reached.set(true);
			Ok(())
		}

		fn get_row_numbers(
			&mut self,
			_group: GroupId,
			_keys: &[EncodedKey],
		) -> Result<Vec<Option<RowNumber>>, ValueError> {
			Ok(Vec::new())
		}

		fn remove_row_number(&mut self, _group: GroupId, _keys: &[EncodedKey]) -> Result<(), ValueError> {
			self.reached.set(true);
			Ok(())
		}

		fn state_remove(&mut self, _keys: &[GroupStateKey]) -> Result<(), ValueError> {
			self.reached.set(true);
			Ok(())
		}

		fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
			per_key::read_batch(self, keys)
		}

		fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
			per_key::write_batch(self, batch)
		}

		fn state_set(&mut self, _rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
			self.reached.set(true);
			Ok(())
		}

		fn group_sweep(
			&mut self,
			groups: &[GroupId],
			limit: usize,
			keyspaces: KeyspaceMask,
		) -> Result<GroupSweep, ValueError> {
			per_key::group_sweep(self, groups, limit, keyspaces)
		}

		fn remove_row_number_for_group(&mut self, _groups: &[GroupId]) -> Result<(), ValueError> {
			Ok(())
		}

		fn batch_time(&self) -> DateTime {
			DateTime::EPOCH
		}
	}

	impl IdentityForgetPass for RecordingHost {
		fn forget_identities(
			&mut self,
			groups: &[GroupId],
			_limit: usize,
		) -> Result<Vec<ForgetPassOutcome>, ValueError> {
			Ok(vec![ForgetPassOutcome::NOTHING; groups.len()])
		}
	}

	impl Resolve for RecordingHost {
		fn dictionary(&mut self, _id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
			Ok(None)
		}

		fn resolve(
			&mut self,
			_dictionary: &Dictionary,
			ids: &[DictionaryEntryId],
		) -> Result<Vec<Option<Value>>, ValueError> {
			Ok(vec![None; ids.len()])
		}
	}

	impl HostContext for RecordingHost {
		fn row_shape_cache(&mut self) -> &mut HashMap<EncodedKey, RowShape> {
			&mut self.row_shape_cache
		}

		fn version(&self) -> CommitVersion {
			CommitVersion(0)
		}

		fn now(&self) -> DateTime {
			DateTime::default()
		}

		fn disarm_timer_by_key(&mut self, _kind: TimerKind, _key: &EncodedKey) -> Result<(), ValueError> {
			Ok(())
		}

		fn join_forget_arm(
			&mut self,
			_side: u8,
			_rows: &[(GroupId, RowNumber, DateTime)],
		) -> Result<(), ValueError> {
			Ok(())
		}

		fn join_forget_clear(
			&mut self,
			_side: u8,
			rows: &[(GroupId, RowNumber)],
		) -> Result<Vec<Option<DateTime>>, ValueError> {
			Ok(vec![None; rows.len()])
		}

		fn join_forget_free(&mut self, _entries: &[JoinDueEntry]) -> Result<(), ValueError> {
			Ok(())
		}

		fn join_forget_min(&mut self) -> Result<Option<DateTime>, ValueError> {
			Ok(None)
		}

		fn join_due_page(
			&mut self,
			_at: DateTime,
			_budget: usize,
			_start: &DueStart,
		) -> Result<JoinDuePage, ValueError> {
			Ok(JoinDuePage {
				due: Vec::new(),
				resume: None,
				more: false,
				next: None,
			})
		}

		fn config_uint8(&self, _key: ConfigKey) -> u64 {
			0
		}

		fn state_range(
			&mut self,
			_range: GroupStateRange,
		) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
			Ok(Vec::new())
		}

		fn state_range_limited(
			&mut self,
			range: GroupStateRange,
			_limit: Option<usize>,
		) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
			self.reached.set(true);
			*self.range.borrow_mut() = Some(range);
			Ok(Vec::new())
		}

		fn forget_group_identities(
			&mut self,
			groups: &[GroupId],
			_limit: usize,
		) -> Result<Vec<ForgetPassOutcome>, ValueError> {
			Ok(vec![ForgetPassOutcome::NOTHING; groups.len()])
		}

		fn get_join_row_numbers(
			&mut self,
			_keys: &[JoinRowMappingKey],
		) -> Result<Vec<Option<RowNumber>>, ValueError> {
			Ok(Vec::new())
		}

		fn get_or_create_join_row_numbers(
			&mut self,
			_keys: &[JoinRowMappingKey],
		) -> Result<Vec<(RowNumber, bool)>, ValueError> {
			Ok(Vec::new())
		}

		fn remove_join_row_numbers(&mut self, _keys: &[JoinRowMappingKey]) -> Result<(), ValueError> {
			Ok(())
		}

		fn remove_join_row_numbers_for_left(&mut self, _tag: u8, _left: u64) -> Result<(), ValueError> {
			Ok(())
		}

		fn dictionary_id_type(&mut self, _dictionary: DictionaryId) -> Option<ValueType> {
			None
		}

		fn dictionary_find(
			&mut self,
			_dictionary: DictionaryId,
			values: &[Value],
		) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
			Ok(vec![None; values.len()])
		}

		fn dictionary_get(
			&mut self,
			_dictionary: DictionaryId,
			ids: &[DictionaryEntryId],
		) -> Result<Vec<Option<Value>>, ValueError> {
			Ok(vec![None; ids.len()])
		}

		fn dictionary_intern(
			&mut self,
			_dictionary: &Dictionary,
			_values: &[Value],
		) -> Result<Vec<DictionaryEntryId>, ValueError> {
			panic!("the recording host never interns a dictionary value")
		}

		fn lookup_read(
			&mut self,
			_storage: StorageId,
			_version: CommitVersion,
			_partitions: &[Partition],
		) -> Result<Vec<Option<(RowNumber, EncodedBytes)>>, ValueError> {
			unreachable!()
		}

		fn lookup_view_read(&self, _view: ViewId, _source: SourceVersion) -> LookupAt {
			unreachable!()
		}

		fn lookup_floor(&self) -> Option<CommitVersion> {
			unreachable!()
		}
	}

	fn framed(keyspace: KeyspaceId) -> Vec<u8> {
		let width = suffix_width_of(keyspace).expect("a fixture keyspace must appear in the catalogue");
		OperatorStateKey::inner_encoded(group_id(), keyspace, vec![0u8; width]).as_slice().to_vec()
	}

	fn with_context(call: impl FnOnce(*mut ExternCContextRaw) -> i32) -> (i32, bool) {
		let (status, reached, _) = with_recording_context(call);
		(status, reached)
	}

	fn with_recording_context(
		call: impl FnOnce(*mut ExternCContextRaw) -> i32,
	) -> (i32, bool, Option<EncodedKeyRange>) {
		let reached = Rc::new(Cell::new(false));
		let range = Rc::new(RefCell::new(None));
		let mut recording = RecordingHost {
			reached: Rc::clone(&reached),
			range: Rc::clone(&range),
			row_shape_cache: HashMap::new(),
		};
		let mut host = ExternCHostContext::new(&mut recording, OperatorClass::Unmanaged);
		let mut ctx = new_extern_c_context(&mut host, OperatorId(1), create_host_callbacks());
		let status = call(&mut ctx as *mut ExternCContextRaw);
		// Guards are asserted on the padded inner bytes the store sees, so the recorded range is converted the
		// same way.
		let seen = range.borrow().clone().map(|recorded| {
			inner_range(&recorded.for_operator(OperatorId(1)))
				.expect("a recorded range addresses operator state")
				.1
		});
		(status, reached.get(), seen)
	}

	fn guest_range(
		ctx: *mut ExternCContextRaw,
		keyspace: KeyspaceId,
		start: Option<&[u8]>,
		end: Option<&[u8]>,
	) -> i32 {
		guest_range_bounds(
			ctx,
			keyspace,
			start.map(|suffix| (suffix, BOUND_INCLUDED)),
			end.map(|suffix| (suffix, BOUND_EXCLUDED)),
		)
	}

	fn guest_range_bounds(
		ctx: *mut ExternCContextRaw,
		keyspace: KeyspaceId,
		start: Option<(&[u8], u8)>,
		end: Option<(&[u8], u8)>,
	) -> i32 {
		let mut iterator: *mut ExternCStateIterator = ptr::null_mut();
		let (start_ptr, start_len, start_type) = match start {
			None => (ptr::null(), 0, BOUND_UNBOUNDED),
			Some((suffix, tag)) => (suffix.as_ptr(), suffix.len(), tag),
		};
		let (end_ptr, end_len, end_type) = match end {
			None => (ptr::null(), 0, BOUND_UNBOUNDED),
			Some((suffix, tag)) => (suffix.as_ptr(), suffix.len(), tag),
		};
		host_state_range(
			1,
			ctx,
			ExternCGroupId {
				bytes: *group_id().as_bytes(),
			},
			keyspace.0,
			start_ptr,
			start_len,
			start_type,
			end_ptr,
			end_len,
			end_type,
			usize::MAX,
			&mut iterator,
		)
	}

	fn group_id() -> GroupId {
		GroupId::hashed(Hash128(7))
	}

	fn padded(prefix: &[u8], fill: u8) -> Vec<u8> {
		let width = suffix_width_of(KeyspaceId::CUSTOM_UNMANAGED)
			.expect("a fixture keyspace must appear in the catalogue");
		let mut bytes = prefix.to_vec();
		bytes.resize(width, fill);
		bytes
	}

	#[test]
	fn a_guest_range_naming_a_host_keyspace_is_refused() {
		// The guard that only checked the two bound keys let a guest name its own keyspace at each end and
		// still be served every host keyspace lying between them, because keys sort by group before
		// keyspace. The keyspace is now a parameter, so it is the one thing the check has to look at.
		let (status, reached, seen) =
			with_recording_context(|ctx| guest_range(ctx, KeyspaceId::TIMER_WHEEL, None, None));

		assert_eq!(status, EXTERN_C_ERROR_INTERNAL, "a guest must not be able to scan the timer wheel");
		assert!(!reached, "and the refusal must land before the host is touched");
		assert!(seen.is_none());
	}

	#[test]
	fn a_guest_range_in_its_own_keyspace_reaches_the_host() {
		// A guard keyed on anything wider than the one keyspace would silently break every guest operator.
		let (status, reached, seen) =
			with_recording_context(|ctx| guest_range(ctx, KeyspaceId::CUSTOM_UNMANAGED, None, None));

		assert_eq!(status, EXTERN_C_OK);
		assert!(reached, "a guest keyspace must still reach the host");
		assert!(seen.is_some());
	}

	#[test]
	fn a_guest_range_cannot_widen_past_the_keyspace_it_names() {
		// The invariant the leak violated: with both ends unbounded, the widest range a guest can ask for
		// is still one keyspace of one group. Bounds no longer decide the span, so no choice of bounds can
		// reach a neighbouring keyspace or a neighbouring group.
		let (_, _, seen) =
			with_recording_context(|ctx| guest_range(ctx, KeyspaceId::CUSTOM_UNMANAGED, None, None));
		let range = seen.expect("an allowed guest range must reach the host");

		let whole = keyspace_inner_range(group_id(), KeyspaceId::CUSTOM_UNMANAGED);
		assert_eq!(range.start, whole.start, "an unbounded start is the keyspace's own first key");
		assert_eq!(range.end, whole.end, "and an unbounded end is the keyspace's own last key");

		let (group, keyspace, _, _) =
			keyspace_inner_range_split(&range).expect("a guest range must confine to one keyspace");
		assert_eq!(group, group_id());
		assert_eq!(keyspace, KeyspaceId::CUSTOM_UNMANAGED);
	}

	#[test]
	fn a_guest_range_narrows_inside_the_keyspace_it_names() {
		// The companion to the widening test: suffix bounds still narrow, they just cannot escape. A guest
		// that could not narrow would have to scan a whole keyspace to read one row. A partial suffix is a
		// prefix, so each bound pads to the keyspace's full width at the edge that keeps that prefix whole:
		// an included start and an excluded end both pad low, so both sit before every key under the prefix.
		let (status, _, seen) = with_recording_context(|ctx| {
			guest_range(ctx, KeyspaceId::CUSTOM_UNMANAGED, Some(&[1u8; 4]), Some(&[9u8; 4]))
		});
		let range = seen.expect("an allowed guest range must reach the host");

		assert_eq!(status, EXTERN_C_OK);
		let (group, keyspace, start, end) =
			keyspace_inner_range_split(&range).expect("a guest range must confine to one keyspace");
		assert_eq!(group, group_id());
		assert_eq!(keyspace, KeyspaceId::CUSTOM_UNMANAGED);
		assert_eq!(start, Bound::Included(padded(&[1u8; 4], 0x00)));
		assert_eq!(end, Bound::Excluded(padded(&[9u8; 4], 0x00)));
	}

	#[test]
	fn a_guest_range_pads_an_excluded_start_to_the_high_edge() {
		// The one bound that pads high. An excluded start must land after every key under its prefix, so
		// padding it low would leak back the very rows the guest excluded; the other three bounds pad low,
		// which makes this the edge a copy-paste silently gets wrong.
		let (status, _, seen) = with_recording_context(|ctx| {
			guest_range_bounds(ctx, KeyspaceId::CUSTOM_UNMANAGED, Some((&[1u8; 4], BOUND_EXCLUDED)), None)
		});
		let range = seen.expect("an allowed guest range must reach the host");

		assert_eq!(status, EXTERN_C_OK);
		let (_, _, start, _) =
			keyspace_inner_range_split(&range).expect("a guest range must confine to one keyspace");
		assert_eq!(start, Bound::Excluded(padded(&[1u8; 4], 0xff)));
	}

	#[test]
	fn a_guest_write_to_the_join_row_forget_keyspace_is_refused() {
		// A guest write reaches the commit path, where routing decodes its body and panics the committer.
		let key = framed(KeyspaceId::JOIN_ROW_FORGET);
		let value = EncodedPodRow::new(&[0u8; 4]);

		let row = [ExternCStateEntry {
			key: ExternCStateSlice {
				ptr: key.as_ptr(),
				len: key.len(),
			},
			value: ExternCStateSlice {
				ptr: value.bytes().as_ptr(),
				len: value.bytes().len(),
			},
		}];
		let key_ref = [ExternCKeyRef {
			ptr: key.as_ptr(),
			len: key.len(),
		}];
		let (set, set_reached) = with_context(|ctx| host_state_set(1, ctx, row.as_ptr(), row.len()));
		let (removed, remove_reached) =
			with_context(|ctx| host_state_remove(1, ctx, key_ref.as_ptr(), key_ref.len()));

		assert_eq!(set, EXTERN_C_ERROR_INTERNAL, "a guest must not be able to write a join row forget entry");
		assert_eq!(removed, EXTERN_C_ERROR_INTERNAL, "nor remove one");
		assert!(!set_reached, "and the refusal must land before the host is touched");
		assert!(!remove_reached);
	}

	#[test]
	fn a_guest_write_to_its_own_keyspace_still_reaches_the_host() {
		// A guard keyed on anything wider than the one keyspace would silently break every guest operator.
		let key = framed(KeyspaceId::CUSTOM_UNMANAGED);
		let value = EncodedPodRow::new(&[0u8; 4]);

		let row = [ExternCStateEntry {
			key: ExternCStateSlice {
				ptr: key.as_ptr(),
				len: key.len(),
			},
			value: ExternCStateSlice {
				ptr: value.bytes().as_ptr(),
				len: value.bytes().len(),
			},
		}];
		let key_ref = [ExternCKeyRef {
			ptr: key.as_ptr(),
			len: key.len(),
		}];
		let (set, set_reached) = with_context(|ctx| host_state_set(1, ctx, row.as_ptr(), row.len()));
		let (removed, remove_reached) =
			with_context(|ctx| host_state_remove(1, ctx, key_ref.as_ptr(), key_ref.len()));

		assert_eq!(set, EXTERN_C_OK);
		assert_eq!(removed, EXTERN_C_OK);
		assert!(set_reached, "a guest keyspace must still reach the host");
		assert!(remove_reached);
	}

	#[test]
	fn a_guest_cannot_arm_or_disarm_the_forget_pass_timer() {
		// A guest that arms the engine's forget pass kind would free managed state on its own schedule.
		let key = [7u8; 4];
		let forget_pass = TimerKind::ForgetPass as u8;

		let (armed, arm_reached) =
			with_context(|ctx| host_arm_timer(1, ctx, 0, forget_pass, key.as_ptr(), key.len()));
		let (disarmed, disarm_reached) =
			with_context(|ctx| host_disarm_timer(1, ctx, 0, forget_pass, key.as_ptr(), key.len()));

		assert_eq!(armed, EXTERN_C_ERROR_INTERNAL, "a guest must not arm the forget pass kind");
		assert_eq!(disarmed, EXTERN_C_ERROR_INTERNAL, "nor disarm it");
		assert!(!arm_reached, "and the refusal must land before the host is touched");
		assert!(!disarm_reached);
	}

	#[test]
	fn a_guest_cannot_rearm_a_unique_kind_in_a_batch() {
		// A batched rearm skips the timer index a unique kind keeps, so the index and the wheel drift apart.
		for kind in [TimerKind::Tick, TimerKind::ForgetPass] {
			let (status, _) = with_context(|ctx| host_rearm_timers(1, ctx, kind as u8, ptr::null(), 0));

			assert_eq!(status, EXTERN_C_ERROR_INTERNAL, "{kind:?}: a batched rearm must be refused");
		}
		let (status, _) = with_context(|ctx| host_rearm_timers(1, ctx, TimerKind::Seal as u8, ptr::null(), 0));
		assert_eq!(status, EXTERN_C_OK, "a batched Seal rearm must still pass");
	}

	#[test]
	fn a_guest_seal_timer_still_reaches_the_host() {
		// A guard wider than the one kind would silently stop every guest timer.
		let key = [7u8; 4];
		let seal = TimerKind::Seal as u8;

		let (armed, arm_reached) = with_context(|ctx| host_arm_timer(1, ctx, 0, seal, key.as_ptr(), key.len()));
		let (disarmed, disarm_reached) =
			with_context(|ctx| host_disarm_timer(1, ctx, 0, seal, key.as_ptr(), key.len()));

		assert_eq!(armed, EXTERN_C_OK);
		assert_eq!(disarmed, EXTERN_C_OK);
		assert!(arm_reached, "a guest timer must still reach the host");
		assert!(disarm_reached);
	}

	fn with_class_context(class: OperatorClass, call: impl FnOnce(*mut ExternCContextRaw) -> i32) -> (i32, bool) {
		let reached = Rc::new(Cell::new(false));
		let mut recording = RecordingHost {
			reached: Rc::clone(&reached),
			range: Rc::new(RefCell::new(None)),
			row_shape_cache: HashMap::new(),
		};
		let mut host = ExternCHostContext::new(&mut recording, class);
		let mut ctx = new_extern_c_context(&mut host, OperatorId(1), create_host_callbacks());
		let status = call(&mut ctx as *mut ExternCContextRaw);
		(status, reached.get())
	}

	const CLASSES: [OperatorClass; 4] =
		[OperatorClass::Managed, OperatorClass::Unmanaged, OperatorClass::Nostate, OperatorClass::Windowed];

	#[test]
	fn each_class_writes_and_removes_only_the_keyspaces_it_owns() {
		// A guest writing another class's keyspace has its rows freed by the wrong owner, or by no one.
		let value = EncodedPodRow::new(&[0u8; 4]);
		for class in CLASSES {
			for keyspace in [
				KeyspaceId::CUSTOM_MANAGED,
				KeyspaceId::CUSTOM_UNMANAGED,
				KeyspaceId::GUEST_ACCUMULATOR,
				KeyspaceId::WINDOW_META,
				KeyspaceId::JOIN_ROW_FORGET,
			] {
				let owns = match class {
					OperatorClass::Managed => keyspace == KeyspaceId::CUSTOM_MANAGED,
					OperatorClass::Unmanaged => keyspace == KeyspaceId::CUSTOM_UNMANAGED,
					OperatorClass::Nostate => false,
					OperatorClass::Windowed => {
						matches!(
							keyspace,
							KeyspaceId::GUEST_ACCUMULATOR | KeyspaceId::WINDOW_META
						)
					}
				};
				let key = framed(keyspace);
				let row = [ExternCStateEntry {
					key: ExternCStateSlice {
						ptr: key.as_ptr(),
						len: key.len(),
					},
					value: ExternCStateSlice {
						ptr: value.bytes().as_ptr(),
						len: value.bytes().len(),
					},
				}];
				let key_ref = [ExternCKeyRef {
					ptr: key.as_ptr(),
					len: key.len(),
				}];
				let (set, set_reached) = with_class_context(class, |ctx| {
					host_state_set(1, ctx, row.as_ptr(), row.len())
				});
				let (removed, remove_reached) = with_class_context(class, |ctx| {
					host_state_remove(1, ctx, key_ref.as_ptr(), key_ref.len())
				});
				let expected = if owns {
					EXTERN_C_OK
				} else {
					EXTERN_C_ERROR_INTERNAL
				};
				assert_eq!((set, set_reached), (expected, owns), "{class:?} setting {keyspace:?}");
				assert_eq!(
					(removed, remove_reached),
					(expected, owns),
					"{class:?} removing {keyspace:?}"
				);
			}
		}
	}

	#[test]
	fn a_windowed_guest_reads_its_window_and_identity_keyspaces_and_nothing_else() {
		// The sweep reads the identity keyspace; a wall that also admitted a host keyspace leaks its rows.
		let meta = framed(KeyspaceId::WINDOW_META);
		let custom = framed(KeyspaceId::CUSTOM_UNMANAGED);
		let get = |key: &[u8]| {
			let keys = [ExternCKeyRef {
				ptr: key.as_ptr(),
				len: key.len(),
			}];
			let mut iterator: *mut ExternCStateIterator = ptr::null_mut();
			let outcome = with_class_context(OperatorClass::Windowed, |ctx| {
				host_state_get(1, ctx, keys.as_ptr(), keys.len(), &mut iterator)
			});
			if !iterator.is_null() {
				host_state_iterator_free(iterator);
			}
			outcome
		};
		assert_eq!(get(&meta), (EXTERN_C_OK, true), "an owned key must reach the host");
		assert_eq!(get(&custom), (EXTERN_C_ERROR_INTERNAL, false), "a custom key must be refused");

		let range = |keyspace| {
			with_class_context(OperatorClass::Windowed, |ctx| guest_range(ctx, keyspace, None, None)).0
		};
		assert_eq!(range(KeyspaceId::GUEST_ROW_MAPPING), EXTERN_C_OK);
		assert_eq!(range(KeyspaceId::TUMBLING_SEAL), EXTERN_C_OK);
		assert_eq!(range(KeyspaceId::TIMER_WHEEL), EXTERN_C_ERROR_INTERNAL);
		assert_eq!(range(KeyspaceId::CUSTOM_MANAGED), EXTERN_C_ERROR_INTERNAL);
	}

	#[test]
	fn one_foreign_key_refuses_the_whole_batch_read() {
		// A batch checked only on its first key would serve every foreign key queued after it.
		let owned = framed(KeyspaceId::CUSTOM_MANAGED);
		let foreign = framed(KeyspaceId::CUSTOM_UNMANAGED);
		let keys = [
			ExternCKeyRef {
				ptr: owned.as_ptr(),
				len: owned.len(),
			},
			ExternCKeyRef {
				ptr: foreign.as_ptr(),
				len: foreign.len(),
			},
		];
		let mut iterator: *mut ExternCStateIterator = ptr::null_mut();
		let (status, _) = with_class_context(OperatorClass::Managed, |ctx| {
			host_state_get(1, ctx, keys.as_ptr(), 1, &mut iterator)
		});
		assert_eq!(status, EXTERN_C_OK, "the owned key alone must be served");
		host_state_iterator_free(iterator);
		let (status, _) = with_class_context(OperatorClass::Managed, |ctx| {
			host_state_get(1, ctx, keys.as_ptr(), keys.len(), &mut iterator)
		});
		assert_eq!(status, EXTERN_C_ERROR_INTERNAL);
	}

	#[test]
	fn one_foreign_key_refuses_the_whole_remove() {
		// The guest is untrusted; a wall checked key by key lets a refused batch remove what came before the
		// foreign key.
		let owned = framed(KeyspaceId::GUEST_ACCUMULATOR);
		let foreign = framed(KeyspaceId::JOIN_LEFT);
		let keys = [
			ExternCKeyRef {
				ptr: owned.as_ptr(),
				len: owned.len(),
			},
			ExternCKeyRef {
				ptr: foreign.as_ptr(),
				len: foreign.len(),
			},
		];
		let (status, reached) = with_class_context(OperatorClass::Windowed, |ctx| {
			host_state_remove(1, ctx, keys.as_ptr(), keys.len())
		});
		assert_eq!(
			(status, reached),
			(EXTERN_C_ERROR_INTERNAL, false),
			"no key of a refused batch may be removed"
		);
	}

	#[test]
	fn a_remove_with_a_null_key_list_is_refused() {
		// A null list with a length makes the host read guest memory it was never given.
		let (status, reached) =
			with_class_context(OperatorClass::Windowed, |ctx| host_state_remove(1, ctx, ptr::null(), 2));
		assert_eq!((status, reached), (EXTERN_C_ERROR_NULL_PTR, false));
	}

	#[test]
	fn a_sweep_naming_a_foreign_keyspace_is_refused() {
		// The guest is untrusted; a mask the host does not wall lets a windowed guest read another class's
		// rows.
		let groups = [ExternCGroupId {
			bytes: *GroupId::hashed(Hash128(5)).as_bytes(),
		}];
		let mut mask = KeyspaceMask::of([KeyspaceId::GUEST_ACCUMULATOR]);
		mask.insert(KeyspaceId::JOIN_LEFT);
		let mut complete = 0u8;
		let mut iterator: *mut ExternCStateIterator = ptr::null_mut();
		let (status, _) = with_class_context(OperatorClass::Windowed, |ctx| {
			host_state_sweep(
				1,
				ctx,
				groups.as_ptr(),
				groups.len(),
				16,
				mask.bits(),
				&mut complete,
				&mut iterator,
			)
		});
		assert_eq!(status, EXTERN_C_ERROR_INTERNAL);
		assert!(iterator.is_null(), "a refused sweep must hand the guest no rows");
	}

	fn batch_slot(key: &[u8], value: &[u8]) -> ExternCBatchSlot {
		ExternCBatchSlot {
			key: ExternCStateSlice {
				ptr: key.as_ptr(),
				len: key.len(),
			},
			read: ExternCStateSlice {
				ptr: ptr::null(),
				len: 0,
			},
			read_present: 0,
			op: 1,
			value: ExternCStateSlice {
				ptr: value.as_ptr(),
				len: value.len(),
			},
		}
	}

	#[test]
	fn a_guest_batch_write_with_one_foreign_key_writes_nothing() {
		// A batch checked while writing lands the owned keys before the foreign one fails the call.
		let owned = framed(KeyspaceId::CUSTOM_MANAGED);
		let foreign = framed(KeyspaceId::CUSTOM_UNMANAGED);
		let value = [7u8];
		let slots = [batch_slot(&owned, &value), batch_slot(&foreign, &value)];
		let (status, reached) = with_class_context(OperatorClass::Managed, |ctx| {
			host_state_batch_write(1, ctx, slots.as_ptr(), 1)
		});
		assert_eq!((status, reached), (EXTERN_C_OK, true), "precondition: the owned slot alone is written");
		let (status, reached) = with_class_context(OperatorClass::Managed, |ctx| {
			host_state_batch_write(1, ctx, slots.as_ptr(), slots.len())
		});
		assert_eq!(status, EXTERN_C_ERROR_INTERNAL, "one foreign key must refuse the whole batch");
		assert!(!reached, "a refused batch must reach no host write");
	}

	#[test]
	fn a_host_keyed_row_number_batch_with_an_empty_key_removes_nothing() {
		// A C guest can skip the sdk check, and at the boundary an empty key names the group row.
		let key = [7u8; 4];
		let keys = [
			ExternCKeyRef {
				ptr: key.as_ptr(),
				len: key.len(),
			},
			ExternCKeyRef {
				ptr: ptr::null(),
				len: 0,
			},
		];
		let group = ExternCGroupId {
			bytes: *GroupId::hashed(Hash128(5)).as_bytes(),
		};
		let (status, reached) = with_context(|ctx| host_remove_row_number(1, ctx, group, keys.as_ptr(), 1));
		assert_eq!(
			(status, reached),
			(EXTERN_C_OK, true),
			"precondition: the non-empty key alone reaches the host"
		);
		let (status, reached) =
			with_context(|ctx| host_remove_row_number(1, ctx, group, keys.as_ptr(), keys.len()));
		assert_eq!(status, EXTERN_C_ERROR_INTERNAL, "an empty key must refuse the whole keyed batch");
		assert!(!reached, "a refused keyed batch must remove nothing");
	}
}

#[cfg(test)]
mod empty_value_boundary_tests {
	use std::ptr::null_mut;

	use reifydb_sdk::common::extern_c::wire::{buffer::ExternCBuffer, status::EXTERN_C_OK};

	use crate::{
		operator::callbacks::extern_c::marshal::write_buffer, procedure::callbacks::extern_c::memory::host_free,
	};

	fn empty_buffer() -> ExternCBuffer {
		ExternCBuffer {
			ptr: null_mut(),
			len: 0,
			cap: 0,
		}
	}

	#[test]
	fn a_zero_length_row_crosses_the_guest_boundary_as_a_present_empty_value() {
		// The store keeps a zero-length row apart from an absent one, so a guest must see it as present.
		let mut output = ExternCBuffer {
			ptr: 1 as *const u8,
			len: 9,
			cap: 9,
		};

		// SAFETY: output is a live, aligned ExternCBuffer this test owns for the whole call.
		let status = unsafe { write_buffer(&mut output as *mut ExternCBuffer, &[]) };

		assert_eq!(status, EXTERN_C_OK, "an empty payload is a present row, not an allocation failure");
		assert!(output.ptr.is_null(), "an empty payload owns no allocation");
		assert_eq!((output.len, output.cap), (0, 0), "an empty payload has length and capacity 0");
	}

	#[test]
	fn a_one_byte_row_does_cross_the_guest_boundary() {
		// A guest frees a row with the length it was handed, so the copy must carry the payload's exact length.
		let mut output = empty_buffer();

		// SAFETY: output is a live, aligned ExternCBuffer this test owns for the whole call.
		let status = unsafe { write_buffer(&mut output as *mut ExternCBuffer, &[0u8]) };

		assert_eq!(status, EXTERN_C_OK);
		assert!(!output.ptr.is_null());
		assert_eq!(output.len, 1);

		// SAFETY: write_buffer returned OK, so ptr owns exactly output.len host-allocated bytes.
		unsafe {
			host_free(output.ptr as *mut u8, output.len);
		}
	}
}

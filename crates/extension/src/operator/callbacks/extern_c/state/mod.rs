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
mod tests;

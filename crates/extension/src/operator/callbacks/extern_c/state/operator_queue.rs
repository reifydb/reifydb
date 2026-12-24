// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, ops::Bound, ptr, slice::from_raw_parts};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	common::OperatorClass,
	key::operator::{
		keyspace::operator_queue::{OPERATOR_QUEUES, operator_queue_slot},
		state::{KeyspaceId, mask::guest_may_address},
	},
	state::operator_queue::OperatorQueueEntry,
};
use reifydb_sdk::{
	common::extern_c::wire::{
		key_ref::ExternCKeyRef,
		status::{EXTERN_C_ERROR_ALLOC, EXTERN_C_ERROR_INTERNAL, EXTERN_C_ERROR_NULL_PTR, EXTERN_C_OK},
	},
	flow::operator::extern_c::wire::{
		context::ExternCContextRaw, iterators::ExternCStateIterator, state::ExternCStateEntry,
	},
};

use super::{StateIteratorInternal, slice_bytes, slice_row, suffix_bound};
use crate::{
	operator::callbacks::extern_c::{
		context::{guest_class, stash_failure, target_host},
		state_iterator,
	},
	procedure::callbacks::extern_c::memory::host_alloc,
};

fn admitted_width(class: OperatorClass, queue: KeyspaceId) -> Option<usize> {
	if !queue.is_operator_queue() || !guest_may_address(class, queue) {
		return None;
	}
	OPERATOR_QUEUES[operator_queue_slot(queue)?].width
}

fn sized_key(bytes: Vec<u8>, width: usize) -> Option<EncodedKey> {
	(bytes.len() == width).then(|| EncodedKey::new(bytes))
}

/// # Safety
/// `iterator_out` must be valid for one pointer write.
unsafe fn open_iterator(entries: Vec<OperatorQueueEntry>, iterator_out: *mut *mut ExternCStateIterator) -> i32 {
	let items = entries.into_iter().map(|(key, row)| (key.as_slice().to_vec(), row.bytes().to_vec())).collect();
	let handle = state_iterator::create_entry_iterator(items);
	let iter_ptr = host_alloc(mem::size_of::<StateIteratorInternal>()) as *mut StateIteratorInternal;
	if iter_ptr.is_null() {
		state_iterator::free_iterator(handle);
		return EXTERN_C_ERROR_ALLOC;
	}
	// SAFETY: `iter_ptr` is a fresh, non-null host allocation sized for StateIteratorInternal, and this
	// function's contract makes `iterator_out` valid for one pointer write.
	unsafe {
		ptr::write(
			iter_ptr,
			StateIteratorInternal {
				handle,
			},
		);
		*iterator_out = iter_ptr as *mut ExternCStateIterator;
	}
	EXTERN_C_OK
}

pub(crate) extern "C" fn host_operator_queue_push(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	queue: u8,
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
	// slice_bytes). Every key is width-checked against an admitted queue before anything reaches the host.
	unsafe {
		let ctx_handle = &mut *ctx;
		let queue = KeyspaceId(queue);
		let Some(width) = admitted_width(guest_class(ctx_handle), queue) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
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
			let Some(key) = sized_key(key, width) else {
				return EXTERN_C_ERROR_INTERNAL;
			};
			decoded.push((key, EncodedPodRow::from(slice_row(value))));
		}
		match host.operator_queue_push(queue, decoded) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

#[allow(clippy::too_many_arguments)]
pub(crate) extern "C" fn host_operator_queue_pop(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	queue: u8,
	from: *const u8,
	from_len: usize,
	from_bound_type: u8,
	through: *const u8,
	through_len: usize,
	limit: usize,
	iterator_out: *mut *mut ExternCStateIterator,
) -> i32 {
	if ctx.is_null() || iterator_out.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}
	if through_len > 0 && through.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx`, `iterator_out` and (for a non-zero `through_len`) `through` are null-checked above, and
	// `from` is read only by suffix_bound, which null-checks it on the arm that reads it; the guest must pass
	// back the ExternCContextRaw the host handed it for this call, both byte pointers valid for their stated
	// lengths and an `iterator_out` valid for one pointer write; the handle is freed via state.iterator_free.
	unsafe {
		let ctx_handle = &mut *ctx;
		let queue = KeyspaceId(queue);
		if admitted_width(guest_class(ctx_handle), queue).is_none() {
			return EXTERN_C_ERROR_INTERNAL;
		}
		let Some(host) = target_host(ctx_handle, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		let Some(from) = suffix_bound(from, from_len, from_bound_type) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		let through = if through_len == 0 {
			&[]
		} else {
			from_raw_parts(through, through_len)
		};
		match host.operator_queue_pop(queue, bound_slice(&from), through, limit) {
			Ok(entries) => open_iterator(entries, iterator_out),
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(crate) extern "C" fn host_operator_queue_first(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	queue: u8,
	from: *const u8,
	from_len: usize,
	from_bound_type: u8,
	iterator_out: *mut *mut ExternCStateIterator,
) -> i32 {
	if ctx.is_null() || iterator_out.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` and `iterator_out` are null-checked above, and `from` is read only by suffix_bound, which
	// null-checks it on the arm that reads it; the guest must pass back the ExternCContextRaw the host handed
	// it for this call, `from` valid for `from_len` bytes and an `iterator_out` valid for one pointer write;
	// the handle is freed via state.iterator_free.
	unsafe {
		let ctx_handle = &mut *ctx;
		let queue = KeyspaceId(queue);
		if admitted_width(guest_class(ctx_handle), queue).is_none() {
			return EXTERN_C_ERROR_INTERNAL;
		}
		let Some(host) = target_host(ctx_handle, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		let Some(from) = suffix_bound(from, from_len, from_bound_type) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		match host.operator_queue_first(queue, bound_slice(&from)) {
			Ok(first) => open_iterator(first.into_iter().collect(), iterator_out),
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

#[allow(clippy::too_many_arguments)]
pub(crate) extern "C" fn host_operator_queue_peek(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	queue: u8,
	from: *const u8,
	from_len: usize,
	from_bound_type: u8,
	limit: usize,
	iterator_out: *mut *mut ExternCStateIterator,
) -> i32 {
	if ctx.is_null() || iterator_out.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: `ctx` and `iterator_out` are null-checked above, and `from` is read only by suffix_bound, which
	// null-checks it on the arm that reads it; the guest must pass back the ExternCContextRaw the host handed
	// it for this call, `from` valid for `from_len` bytes and an `iterator_out` valid for one pointer write;
	// the handle is freed via state.iterator_free.
	unsafe {
		let ctx_handle = &mut *ctx;
		let queue = KeyspaceId(queue);
		if admitted_width(guest_class(ctx_handle), queue).is_none() {
			return EXTERN_C_ERROR_INTERNAL;
		}
		let Some(host) = target_host(ctx_handle, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		let Some(from) = suffix_bound(from, from_len, from_bound_type) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		match host.operator_queue_peek(queue, bound_slice(&from), limit) {
			Ok(entries) => open_iterator(entries, iterator_out),
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(crate) extern "C" fn host_operator_queue_remove(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	queue: u8,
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
		let queue = KeyspaceId(queue);
		let Some(width) = admitted_width(guest_class(ctx_handle), queue) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		let Some(host) = target_host(ctx_handle, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		let key_refs = if keys_len == 0 {
			&[]
		} else {
			from_raw_parts(keys, keys_len)
		};
		let mut decoded = Vec::with_capacity(key_refs.len());
		for key_ref in key_refs {
			if key_ref.len > 0 && key_ref.ptr.is_null() {
				return EXTERN_C_ERROR_NULL_PTR;
			}
			let bytes = if key_ref.len == 0 {
				Vec::new()
			} else {
				from_raw_parts(key_ref.ptr, key_ref.len).to_vec()
			};
			let Some(key) = sized_key(bytes, width) else {
				return EXTERN_C_ERROR_INTERNAL;
			};
			decoded.push(key);
		}
		match host.operator_queue_remove(queue, &decoded) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

fn bound_slice(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
	bound.as_ref().map(Vec::as_slice)
}

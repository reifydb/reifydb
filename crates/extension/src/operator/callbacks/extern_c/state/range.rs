// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, ptr};

use reifydb_model::key::operator::state::{
	KeyspaceId,
	group::GroupId,
	group_key::GroupStateRange,
	mask::{KeyspaceMask, guest_may_address},
};
use reifydb_sdk::{
	common::extern_c::wire::status::{
		EXTERN_C_END_OF_ITERATION, EXTERN_C_ERROR_ALLOC, EXTERN_C_ERROR_INTERNAL, EXTERN_C_ERROR_NULL_PTR,
		EXTERN_C_OK,
	},
	flow::operator::extern_c::wire::{
		context::ExternCContextRaw,
		iterators::ExternCStateIterator,
		state::{ExternCGroupId, ExternCStateEntry, ExternCStateSlice},
	},
};

use crate::{
	operator::callbacks::extern_c::{
		context::{guest_class, stash_failure, target_host},
		state::{StateIteratorInternal, host_group, iterator_entries, suffix_bound},
		state_iterator::{self},
	},
	procedure::callbacks::extern_c::memory::{host_alloc, host_free},
};

#[cfg_attr(not(test), unsafe(no_mangle))]
pub(crate) extern "C" fn host_state_range(
	operator_id: u64,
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
		if keyspace.is_operator_queue() || !guest_may_address(guest_class(ctx_handle), keyspace) {
			return EXTERN_C_ERROR_INTERNAL;
		}
		let Some(host) = target_host(ctx_handle, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};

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
pub(crate) extern "C" fn host_state_sweep(
	operator_id: u64,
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
		let Some(host) = target_host(ctx_handle, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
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

pub(crate) extern "C" fn host_state_take_scanned_cells(
	operator_id: u64,
	ctx: *mut ExternCContextRaw,
	groups_out: *mut ExternCGroupId,
	groups_cap: usize,
	groups_len_out: *mut usize,
	iterator_out: *mut *mut ExternCStateIterator,
) -> i32 {
	if ctx.is_null() || groups_out.is_null() || groups_len_out.is_null() || iterator_out.is_null() {
		return EXTERN_C_ERROR_NULL_PTR;
	}

	// SAFETY: every pointer is null-checked above; the guest must pass back the ExternCContextRaw the host
	// handed it for this call, `groups_out` valid and aligned for `groups_cap` ExternCGroupId writes, and
	// `groups_len_out` and `iterator_out` valid for one write each; no more than `groups_cap` groups are
	// written, and the handle is freed via state.iterator_free.
	unsafe {
		let ctx_handle = &mut *ctx;
		if !guest_may_address(guest_class(ctx_handle), KeyspaceId::GUEST_WINDOW_CELL) {
			return EXTERN_C_ERROR_INTERNAL;
		}
		let Some(host) = target_host(ctx_handle, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};

		match host.take_scanned_cells() {
			Ok(cells) if cells.len() > groups_cap => EXTERN_C_ERROR_INTERNAL,
			Ok(cells) => {
				let groups: Vec<GroupId> = cells.iter().map(|cell| cell.group).collect();
				let rows = cells.into_iter().flat_map(|cell| cell.rows).collect();
				let handle = state_iterator::create_iterator(iterator_entries(rows));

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

				for (index, group) in groups.iter().enumerate() {
					groups_out.add(index).write(ExternCGroupId {
						bytes: *group.as_bytes(),
					});
				}
				*groups_len_out = groups.len();
				*iterator_out = iter_ptr as *mut ExternCStateIterator;
				EXTERN_C_OK
			}
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

#[cfg_attr(not(test), unsafe(no_mangle))]
pub(crate) extern "C" fn host_state_iterator_next(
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
pub(crate) extern "C" fn host_state_iterator_free(iterator: *mut ExternCStateIterator) {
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

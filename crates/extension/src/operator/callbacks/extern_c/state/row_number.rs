// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::key::operator::state::group::GroupId;
use reifydb_sdk::{
	common::extern_c::wire::{
		key_ref::ExternCKeyRef,
		status::{EXTERN_C_ERROR_INTERNAL, EXTERN_C_ERROR_NULL_PTR, EXTERN_C_OK},
	},
	flow::operator::extern_c::wire::{context::ExternCContextRaw, state::ExternCGroupId},
};
use reifydb_value::value::row_number::RowNumber;

use crate::operator::callbacks::extern_c::{
	context::{stash_failure, target_host},
	marshal::encoded_keys,
	state::host_group,
};

pub(crate) extern "C" fn host_get_or_create_row_numbers(
	operator_id: u64,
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
		let Some(host) = target_host(&mut *ctx, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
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

pub(crate) extern "C" fn host_get_row_numbers(
	operator_id: u64,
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
		let Some(host) = target_host(&mut *ctx, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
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

pub(crate) extern "C" fn host_remove_row_number(
	operator_id: u64,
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
		let Some(host) = target_host(&mut *ctx, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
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

pub(crate) extern "C" fn host_remove_row_number_for_group(
	operator_id: u64,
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
		let Some(host) = target_host(&mut *ctx, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		let group_ids: Vec<GroupId> = (0..groups_len).map(|index| host_group(*groups.add(index))).collect();
		match host.remove_row_number_for_group(&group_ids) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(crate) extern "C" fn host_mint_row_numbers(
	operator_id: u64,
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
		let Some(host) = target_host(&mut *ctx, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		match host.mint_row_numbers(count as usize) {
			Ok(first) => {
				*first_out = first.0;
				EXTERN_C_OK
			}
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(crate) extern "C" fn host_get_row_numbers_for_groups(
	operator_id: u64,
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
		let Some(host) = target_host(&mut *ctx, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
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

pub(crate) extern "C" fn host_set_row_numbers_for_groups(
	operator_id: u64,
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
		let Some(host) = target_host(&mut *ctx, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
		let rows: Vec<(GroupId, RowNumber)> = (0..len)
			.map(|index| (host_group(*groups.add(index)), RowNumber(*row_numbers.add(index))))
			.collect();
		match host.set_row_numbers_for_groups(&rows) {
			Ok(()) => EXTERN_C_OK,
			Err(err) => stash_failure(&*ctx, err),
		}
	}
}

pub(crate) extern "C" fn host_forget_group_identities(
	operator_id: u64,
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
		let Some(host) = target_host(&mut *ctx, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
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

pub(crate) extern "C" fn host_get_or_create_row_numbers_for_groups(
	operator_id: u64,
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
		let Some(host) = target_host(&mut *ctx, operator_id) else {
			return EXTERN_C_ERROR_INTERNAL;
		};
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

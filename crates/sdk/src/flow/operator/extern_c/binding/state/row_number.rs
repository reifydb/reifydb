// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::key::operator::state::group::GroupId;
use reifydb_flow_async::operator::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_value::{count::Count, value::row_number::RowNumber};

use crate::{
	common::extern_c::wire::status::EXTERN_C_OK,
	error::SdkError,
	flow::operator::{
		context::check_row_number_keys,
		extern_c::{
			binding::{
				context::ExternCContext,
				state::{key_refs, wire_group},
			},
			wire::state::ExternCGroupId,
		},
	},
};

pub(crate) fn get_or_create_row_numbers_for_groups(
	ctx: &mut ExternCContext,
	groups: &[GroupId],
) -> Result<Vec<(RowNumber, bool)>, SdkError> {
	if groups.is_empty() {
		return Ok(Vec::new());
	}
	let group_ids: Vec<ExternCGroupId> = groups.iter().map(|group| wire_group(*group)).collect();
	let mut row_numbers = vec![0u64; groups.len()];
	let mut is_new = vec![0u8; groups.len()];

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; group_ids is a live array of exactly groups.len() wire group ids, and
	// row_numbers and is_new are live, initialised arrays of exactly groups.len() slots each for the host to fill.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.get_or_create_row_numbers_for_groups)(
			(*ctx.ctx).operator_id,
			ctx.ctx,
			group_ids.as_ptr(),
			group_ids.len(),
			row_numbers.as_mut_ptr(),
			is_new.as_mut_ptr(),
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!(
				"host_get_or_create_row_numbers_for_groups failed with code {}",
				result
			)));
		}
	}

	Ok(row_numbers.into_iter().zip(is_new).map(|(rn, new)| (RowNumber(rn), new != 0)).collect())
}

pub(crate) fn forget_group_identities(
	ctx: &mut ExternCContext,
	groups: &[GroupId],
	limit: usize,
) -> Result<Vec<ForgetPassOutcome>, SdkError> {
	if groups.is_empty() {
		return Ok(Vec::new());
	}
	let group_ids: Vec<ExternCGroupId> = groups.iter().map(|group| wire_group(*group)).collect();
	let mut removed = vec![0usize; groups.len()];
	let mut more = vec![0u8; groups.len()];

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null, and the host keeps the ExternCContextRaw alive
	// and aligned for the whole guest call; group_ids, removed and more are live arrays of exactly
	// groups.len() elements, the first only read and the other two only written by the callback.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.forget_group_identities)(
			(*ctx.ctx).operator_id,
			ctx.ctx,
			group_ids.as_ptr(),
			group_ids.len(),
			limit,
			removed.as_mut_ptr(),
			more.as_mut_ptr(),
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!(
				"host_forget_group_identities failed with code {}",
				result
			)));
		}
	}

	Ok(removed
		.into_iter()
		.zip(more)
		.map(|(removed, more)| ForgetPassOutcome {
			removed: Count::new(removed as u64),
			more: more != 0,
		})
		.collect())
}

pub(crate) fn get_or_create_row_numbers(
	ctx: &mut ExternCContext,
	group: GroupId,
	keys: &[EncodedKey],
) -> Result<Vec<(RowNumber, bool)>, SdkError> {
	if keys.is_empty() {
		return Ok(Vec::new());
	}
	let key_refs = key_refs(keys);
	let mut row_numbers = vec![0u64; keys.len()];
	let mut is_new = vec![0u8; keys.len()];

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; key_refs borrows keys for the duration of the call, and row_numbers and is_new are
	// live, initialised arrays of exactly keys.len() slots each for the host to fill.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.get_or_create_row_numbers)(
			(*ctx.ctx).operator_id,
			ctx.ctx,
			wire_group(group),
			key_refs.as_ptr(),
			key_refs.len(),
			row_numbers.as_mut_ptr(),
			is_new.as_mut_ptr(),
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!(
				"host_get_or_create_row_numbers failed with code {}",
				result
			)));
		}
	}

	Ok(row_numbers.into_iter().zip(is_new).map(|(rn, new)| (RowNumber(rn), new != 0)).collect())
}

pub(crate) fn get_row_numbers(
	ctx: &mut ExternCContext,
	group: GroupId,
	keys: &[EncodedKey],
) -> Result<Vec<Option<RowNumber>>, SdkError> {
	if keys.is_empty() {
		return Ok(Vec::new());
	}
	let key_refs = key_refs(keys);
	let mut row_numbers = vec![0u64; keys.len()];
	let mut present = vec![0u8; keys.len()];

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; key_refs borrows keys for the duration of the call, and row_numbers and present
	// are live, initialised arrays of exactly keys.len() slots each for the host to fill.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.get_row_numbers)(
			(*ctx.ctx).operator_id,
			ctx.ctx,
			wire_group(group),
			key_refs.as_ptr(),
			key_refs.len(),
			row_numbers.as_mut_ptr(),
			present.as_mut_ptr(),
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_get_row_numbers failed with code {}", result)));
		}
	}

	Ok(row_numbers.into_iter().zip(present).map(|(rn, present)| (present != 0).then_some(RowNumber(rn))).collect())
}

pub(crate) fn remove_row_number(ctx: &mut ExternCContext, group: GroupId, keys: &[EncodedKey]) -> Result<(), SdkError> {
	check_row_number_keys(keys)?;
	if keys.is_empty() {
		return Ok(());
	}
	let key_refs = key_refs(keys);

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; key_refs borrows keys for the duration of the call, which only reads them.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.remove_row_number)(
			(*ctx.ctx).operator_id,
			ctx.ctx,
			wire_group(group),
			key_refs.as_ptr(),
			key_refs.len(),
		);
		if result == EXTERN_C_OK {
			Ok(())
		} else {
			Err(SdkError::Other(format!("host_remove_row_number failed with code {}", result)))
		}
	}
}

pub(crate) fn remove_row_number_for_group(ctx: &mut ExternCContext, groups: &[GroupId]) -> Result<(), SdkError> {
	if groups.is_empty() {
		return Ok(());
	}
	let group_ids: Vec<ExternCGroupId> = groups.iter().map(|group| wire_group(*group)).collect();

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; group_ids is a live array of exactly groups.len() wire group ids the callback
	// only reads.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.remove_row_number_for_group)(
			(*ctx.ctx).operator_id,
			ctx.ctx,
			group_ids.as_ptr(),
			group_ids.len(),
		);
		if result == EXTERN_C_OK {
			Ok(())
		} else {
			Err(SdkError::Other(format!("host_remove_row_number_for_group failed with code {}", result)))
		}
	}
}

pub(crate) fn mint_row_numbers(ctx: &mut ExternCContext, count: usize) -> Result<RowNumber, SdkError> {
	let mut first = 0u64;

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null, and the host keeps the ExternCContextRaw alive
	// and aligned for the whole guest call; first is a local stack slot.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.mint_row_numbers)(
			(*ctx.ctx).operator_id,
			ctx.ctx,
			count as u64,
			&mut first,
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_mint_row_numbers failed with code {}", result)));
		}
	}

	Ok(RowNumber(first))
}

pub(crate) fn get_row_numbers_for_groups(
	ctx: &mut ExternCContext,
	groups: &[GroupId],
) -> Result<Vec<Option<RowNumber>>, SdkError> {
	if groups.is_empty() {
		return Ok(Vec::new());
	}
	let group_ids: Vec<ExternCGroupId> = groups.iter().map(|group| wire_group(*group)).collect();
	let mut row_numbers = vec![0u64; groups.len()];
	let mut present = vec![0u8; groups.len()];

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; group_ids is a live array of exactly groups.len() wire group ids the callback
	// only reads, and row_numbers and present are live, initialised arrays of exactly groups.len() slots each.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.get_row_numbers_for_groups)(
			(*ctx.ctx).operator_id,
			ctx.ctx,
			group_ids.as_ptr(),
			group_ids.len(),
			row_numbers.as_mut_ptr(),
			present.as_mut_ptr(),
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!(
				"host_get_row_numbers_for_groups failed with code {}",
				result
			)));
		}
	}

	Ok(row_numbers.into_iter().zip(present).map(|(rn, present)| (present != 0).then_some(RowNumber(rn))).collect())
}

pub(crate) fn set_row_numbers_for_groups(
	ctx: &mut ExternCContext,
	rows: &[(GroupId, RowNumber)],
) -> Result<(), SdkError> {
	if rows.is_empty() {
		return Ok(());
	}
	let group_ids: Vec<ExternCGroupId> = rows.iter().map(|(group, _)| wire_group(*group)).collect();
	let row_numbers: Vec<u64> = rows.iter().map(|(_, row)| row.0).collect();

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; group_ids and row_numbers are live arrays of exactly rows.len() slots each the
	// callback only reads.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.set_row_numbers_for_groups)(
			(*ctx.ctx).operator_id,
			ctx.ctx,
			group_ids.as_ptr(),
			row_numbers.as_ptr(),
			rows.len(),
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!(
				"host_set_row_numbers_for_groups failed with code {}",
				result
			)));
		}
	}
	Ok(())
}

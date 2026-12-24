// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, ptr::null_mut};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow},
};
use reifydb_model::{key::operator::state::KeyspaceId, state::operator_queue::OperatorQueueEntry};

use super::{collect_iterator_results, key_refs, slice, wire_bound};
use crate::{
	common::extern_c::wire::status::EXTERN_C_OK,
	error::SdkError,
	flow::operator::{
		context::GuestBound,
		extern_c::{
			binding::context::ExternCContext,
			wire::{iterators::ExternCStateIterator, state::ExternCStateEntry},
		},
	},
};

fn guest_bound(bound: Bound<&[u8]>) -> GuestBound<'_> {
	match bound {
		Bound::Unbounded => GuestBound::Unbounded,
		Bound::Included(suffix) => GuestBound::Included(suffix),
		Bound::Excluded(suffix) => GuestBound::Excluded(suffix),
	}
}

fn entries(raw: Vec<(EncodedKey, EncodedBytes)>) -> Vec<OperatorQueueEntry> {
	raw.into_iter().map(|(key, bytes)| (key, EncodedPodRow::from(bytes))).collect()
}

pub(crate) fn operator_queue_push(
	ctx: &mut ExternCContext,
	queue: KeyspaceId,
	rows: &[OperatorQueueEntry],
) -> Result<(), SdkError> {
	if rows.is_empty() {
		return Ok(());
	}
	let wire: Vec<ExternCStateEntry> = rows
		.iter()
		.map(|(key, row)| ExternCStateEntry {
			key: slice(key.as_bytes()),
			value: slice(row.bytes().as_ref()),
		})
		.collect();

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; wire borrows rows that outlive the callback, which only reads them.
	let result = unsafe {
		((*ctx.ctx).callbacks.state.operator_queue_push)(
			ctx.target().0,
			ctx.ctx,
			queue.0,
			wire.as_ptr(),
			wire.len(),
		)
	};
	if result != EXTERN_C_OK {
		return Err(SdkError::Other(format!("host_operator_queue_push failed with code {}", result)));
	}
	Ok(())
}

pub(crate) fn operator_queue_pop(
	ctx: &mut ExternCContext,
	queue: KeyspaceId,
	from: Bound<&[u8]>,
	through: &[u8],
	limit: usize,
) -> Result<Vec<OperatorQueueEntry>, SdkError> {
	let mut iterator: *mut ExternCStateIterator = null_mut();
	let (from_ptr, from_len, from_bound_type) = wire_bound(guest_bound(from));

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; the bound and `through` borrow bytes that outlive the callback. The handle the
	// host opens is passed once to collect_iterator_results, which owns and frees it.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.operator_queue_pop)(
			ctx.target().0,
			ctx.ctx,
			queue.0,
			from_ptr,
			from_len,
			from_bound_type,
			through.as_ptr(),
			through.len(),
			limit,
			&mut iterator,
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_operator_queue_pop failed with code {}", result)));
		}
		Ok(entries(collect_iterator_results(ctx, iterator)?))
	}
}

pub(crate) fn operator_queue_first(
	ctx: &ExternCContext,
	queue: KeyspaceId,
	from: Bound<&[u8]>,
) -> Result<Option<OperatorQueueEntry>, SdkError> {
	let mut iterator: *mut ExternCStateIterator = null_mut();
	let (from_ptr, from_len, from_bound_type) = wire_bound(guest_bound(from));

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; the bound borrows bytes that outlive the callback. The handle the host opens is
	// passed once to collect_iterator_results, which owns and frees it.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.operator_queue_first)(
			ctx.target().0,
			ctx.ctx,
			queue.0,
			from_ptr,
			from_len,
			from_bound_type,
			&mut iterator,
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_operator_queue_first failed with code {}", result)));
		}
		Ok(entries(collect_iterator_results(ctx, iterator)?).pop())
	}
}

pub(crate) fn operator_queue_peek(
	ctx: &ExternCContext,
	queue: KeyspaceId,
	from: Bound<&[u8]>,
	limit: usize,
) -> Result<Vec<OperatorQueueEntry>, SdkError> {
	let mut iterator: *mut ExternCStateIterator = null_mut();
	let (from_ptr, from_len, from_bound_type) = wire_bound(guest_bound(from));

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; the bound borrows bytes that outlive the callback. The handle the host opens is
	// passed once to collect_iterator_results, which owns and frees it.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.operator_queue_peek)(
			ctx.target().0,
			ctx.ctx,
			queue.0,
			from_ptr,
			from_len,
			from_bound_type,
			limit,
			&mut iterator,
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_operator_queue_peek failed with code {}", result)));
		}
		Ok(entries(collect_iterator_results(ctx, iterator)?))
	}
}

pub(crate) fn operator_queue_remove(
	ctx: &mut ExternCContext,
	queue: KeyspaceId,
	keys: &[EncodedKey],
) -> Result<(), SdkError> {
	if keys.is_empty() {
		return Ok(());
	}
	let key_refs = key_refs(keys);

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; key_refs borrows keys that outlive the callback, which only reads them.
	let result = unsafe {
		((*ctx.ctx).callbacks.state.operator_queue_remove)(
			ctx.target().0,
			ctx.ctx,
			queue.0,
			key_refs.as_ptr(),
			key_refs.len(),
		)
	};
	if result != EXTERN_C_OK {
		return Err(SdkError::Other(format!("host_operator_queue_remove failed with code {}", result)));
	}
	Ok(())
}

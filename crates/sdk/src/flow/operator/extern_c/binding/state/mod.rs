// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod operator_queue;
pub(crate) mod row_number;
pub(crate) mod timer;

use std::{ptr, ptr::null_mut, slice::from_raw_parts};

use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_flow_async::operator::state::cell_close::CELL_SCAN_PAIRS;
use reifydb_model::{
	actors::pending::PendingWrite,
	key::operator::state::{KeyspaceId, group::GroupId, mask::KeyspaceMask},
	state::batch::StateBatch,
};
use reifydb_value::util::cowvec::CowVec;
use tracing::{Span, instrument};

use crate::{
	common::extern_c::wire::{
		buffer::ExternCBuffer,
		key_ref::ExternCKeyRef,
		status::{EXTERN_C_END_OF_ITERATION, EXTERN_C_OK},
	},
	error::SdkError,
	flow::operator::{
		context::GuestBound,
		extern_c::{
			binding::context::ExternCContext,
			wire::{
				iterators::ExternCStateIterator,
				state::{
					EXTERN_C_BATCH_OP_NONE, EXTERN_C_BATCH_OP_REMOVE, EXTERN_C_BATCH_OP_SET,
					ExternCBatchSlot, ExternCGroupId, ExternCStateEntry, ExternCStateSlice,
				},
			},
		},
	},
};

const _: () = assert!(
	size_of::<ExternCGroupId>() == GroupId::WIDTH,
	"the wire group id must stay exactly as wide as GroupId, or the group array stride reads across elements"
);

const BOUND_UNBOUNDED: u8 = 0;
const BOUND_INCLUDED: u8 = 1;
const BOUND_EXCLUDED: u8 = 2;
const ITERATOR_BATCH_CAP: usize = 256;

type ScannedRows = Vec<(EncodedKey, EncodedBytes)>;

fn wire_group(group: GroupId) -> ExternCGroupId {
	ExternCGroupId {
		bytes: *group.as_bytes(),
	}
}

unsafe fn take_buffer(ctx: &ExternCContext, buffer: ExternCBuffer) -> EncodedBytes {
	if buffer.ptr.is_null() {
		return EncodedBytes(CowVec::new(Vec::new()));
	}
	// SAFETY: callers pass the live ExternCContext of this guest call and a buffer the host wrote on EXTERN_C_OK; a
	// non-null ptr owns buffer.len initialised bytes, copied out before memory.free releases them with the length
	// they were allocated at.
	unsafe {
		let bytes = from_raw_parts(buffer.ptr, buffer.len).to_vec();
		((*ctx.ctx).callbacks.memory.free)(buffer.ptr as *mut u8, buffer.len);
		EncodedBytes(CowVec::new(bytes))
	}
}

#[instrument(name = "flow::operator::state::extern_c:batch_read", level = "trace", skip(ctx, keys), fields(
	operator_id = ctx.operator_id().0,
	key_count = keys.len()
))]
pub(crate) fn batch_read(ctx: &ExternCContext, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, SdkError> {
	if keys.is_empty() {
		return Ok(Vec::new());
	}
	let key_refs = key_refs(keys);
	let mut rows = vec![ExternCBuffer::empty(); keys.len()];
	let mut present = vec![0u8; keys.len()];

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; key_refs borrows keys that outlive the callback, and rows and present are live,
	// initialised arrays of exactly keys.len() slots for the host to fill. On EXTERN_C_OK every present slot
	// holds a buffer the host wrote, handed to take_buffer exactly once; on any other status the host has
	// written or freed nothing the guest must release.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.batch_read)(
			ctx.target().0,
			ctx.ctx,
			key_refs.as_ptr(),
			key_refs.len(),
			rows.as_mut_ptr(),
			present.as_mut_ptr(),
		);
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_state_batch_read failed with code {}", result)));
		}
		Ok(rows.into_iter()
			.zip(present)
			.map(|(row, present)| (present != 0).then(|| take_buffer(ctx, row)))
			.collect())
	}
}

#[instrument(name = "flow::operator::state::extern_c:batch_write", level = "trace", skip(ctx, batch), fields(
	operator_id = ctx.operator_id().0,
	slot_count = batch.len()
))]
pub(crate) fn batch_write(ctx: &mut ExternCContext, batch: &StateBatch) -> Result<(), SdkError> {
	let slots: Vec<ExternCBatchSlot> = (0..batch.len())
		.map(|slot| {
			let (op, value) = match batch.op(slot) {
				None => (EXTERN_C_BATCH_OP_NONE, &[][..]),
				Some(PendingWrite::Set(bytes)) => (EXTERN_C_BATCH_OP_SET, bytes.as_ref()),
				Some(PendingWrite::Remove {
					..
				}) => (EXTERN_C_BATCH_OP_REMOVE, &[][..]),
			};
			let read = batch.value(slot);
			ExternCBatchSlot {
				key: slice(batch.key(slot).as_slice()),
				read: slice(read.map_or(&[][..], |row| row.bytes().as_ref())),
				read_present: u8::from(read.is_some()),
				op,
				value: slice(value),
			}
		})
		.collect();

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; every slice in slots borrows the batch, which outlives the callback, and the
	// host only reads them.
	unsafe {
		let result =
			((*ctx.ctx).callbacks.state.batch_write)(ctx.target().0, ctx.ctx, slots.as_ptr(), slots.len());
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_state_batch_write failed with code {}", result)));
		}
	}
	Ok(())
}

fn slice(bytes: &[u8]) -> ExternCStateSlice {
	ExternCStateSlice {
		ptr: bytes.as_ptr(),
		len: bytes.len(),
	}
}

#[instrument(name = "flow::operator::state::extern_c:set", level = "trace", skip(ctx, rows), fields(
	operator_id = ctx.operator_id().0,
	row_count = rows.len()
))]
pub(crate) fn set(ctx: &mut ExternCContext, rows: &[(EncodedKey, EncodedBytes)]) -> Result<(), SdkError> {
	if rows.is_empty() {
		return Ok(());
	}
	let entries: Vec<ExternCStateEntry> = rows
		.iter()
		.map(|(key, value)| ExternCStateEntry {
			key: ExternCStateSlice {
				ptr: key.as_bytes().as_ptr(),
				len: key.as_bytes().len(),
			},
			value: ExternCStateSlice {
				ptr: value.as_ref().as_ptr(),
				len: value.len(),
			},
		})
		.collect();

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; entries borrows rows that outlive the callback, which only reads them.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.set)(ctx.target().0, ctx.ctx, entries.as_ptr(), entries.len());
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_state_set failed with code {}", result)));
		}
	}
	Ok(())
}

#[instrument(name = "flow::operator::state::extern_c:remove", level = "trace", skip(ctx, keys), fields(
	operator_id = ctx.operator_id().0,
	key_count = keys.len()
))]
pub(crate) fn remove(ctx: &mut ExternCContext, keys: &[EncodedKey]) -> Result<(), SdkError> {
	if keys.is_empty() {
		return Ok(());
	}
	let key_refs = key_refs(keys);

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; key_refs borrows keys that outlive the callback, which only reads them.
	unsafe {
		let result =
			((*ctx.ctx).callbacks.state.remove)(ctx.target().0, ctx.ctx, key_refs.as_ptr(), key_refs.len());
		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_state_remove failed with code {}", result)));
		}
	}
	Ok(())
}

#[instrument(name = "flow::operator::state::extern_c:get", level = "trace", skip(ctx, keys), fields(
	operator_id = ctx.operator_id().0,
	key_count = keys.len(),
	result_count
))]
pub(crate) fn get(ctx: &ExternCContext, keys: &[EncodedKey]) -> Result<Vec<(EncodedKey, EncodedBytes)>, SdkError> {
	if keys.is_empty() {
		Span::current().record("result_count", 0);
		return Ok(Vec::new());
	}

	let key_refs: Vec<ExternCKeyRef> = keys
		.iter()
		.map(|key| {
			let bytes = key.as_bytes();
			ExternCKeyRef {
				ptr: bytes.as_ptr(),
				len: bytes.len(),
			}
		})
		.collect();

	let mut iterator: *mut ExternCStateIterator = null_mut();

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; key_refs borrows keys that outlive the callback. The handle the host opens is
	// passed once to collect_iterator_results, discharging its precondition that the handle is fresh and freed
	// exactly there.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.get)(
			ctx.target().0,
			ctx.ctx,
			key_refs.as_ptr(),
			key_refs.len(),
			&mut iterator,
		);

		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_state_get failed with code {}", result)));
		}

		collect_iterator_results(ctx, iterator)
	}
}

fn wire_bound(bound: GuestBound<'_>) -> (*const u8, usize, u8) {
	match bound {
		GuestBound::Unbounded => (null_mut(), 0, BOUND_UNBOUNDED),
		GuestBound::Included(suffix) => (suffix.as_ptr(), suffix.len(), BOUND_INCLUDED),
		GuestBound::Excluded(suffix) => (suffix.as_ptr(), suffix.len(), BOUND_EXCLUDED),
	}
}

#[instrument(name = "flow::operator::extern_c::binding::state::range", level = "trace", skip(ctx), fields(
	operator_id = ctx.operator_id().0,
	result_count
))]
pub(crate) fn range(
	ctx: &ExternCContext,
	group: GroupId,
	keyspace: KeyspaceId,
	start: GuestBound<'_>,
	end: GuestBound<'_>,
	limit: usize,
) -> Result<Vec<(EncodedKey, EncodedBytes)>, SdkError> {
	let mut iterator: *mut ExternCStateIterator = null_mut();

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; each bound pointer is null with length 0 or borrows a suffix that outlives the
	// callback. The handle the host opens is passed once to collect_iterator_results, which owns and frees it.
	unsafe {
		let (start_ptr, start_len, start_bound_type) = wire_bound(start);
		let (end_ptr, end_len, end_bound_type) = wire_bound(end);

		let result = ((*ctx.ctx).callbacks.state.range)(
			ctx.target().0,
			ctx.ctx,
			wire_group(group),
			keyspace.0,
			start_ptr,
			start_len,
			start_bound_type,
			end_ptr,
			end_len,
			end_bound_type,
			limit,
			&mut iterator,
		);

		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_state_range failed with code {}", result)));
		}

		collect_iterator_results(ctx, iterator)
	}
}

pub(crate) fn sweep(
	ctx: &ExternCContext,
	groups: &[GroupId],
	limit: usize,
	keyspaces: KeyspaceMask,
) -> Result<(Vec<(EncodedKey, EncodedBytes)>, bool), SdkError> {
	let wire: Vec<ExternCGroupId> = groups.iter().map(|group| wire_group(*group)).collect();
	let mut iterator: *mut ExternCStateIterator = null_mut();
	let mut complete = 0u8;

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; the group slice and the complete slot outlive the callback. The handle the host
	// opens is passed once to collect_iterator_results, which owns and frees it.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.sweep)(
			ctx.target().0,
			ctx.ctx,
			wire.as_ptr(),
			wire.len(),
			limit,
			keyspaces.bits(),
			&mut complete,
			&mut iterator,
		);

		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!("host_state_sweep failed with code {}", result)));
		}

		Ok((collect_iterator_results(ctx, iterator)?, complete != 0))
	}
}

pub(crate) fn take_scanned_cells(ctx: &ExternCContext) -> Result<(Vec<GroupId>, ScannedRows), SdkError> {
	let mut groups = [wire_group(GroupId::ROOT); CELL_SCAN_PAIRS];
	let mut groups_len = 0usize;
	let mut iterator: *mut ExternCStateIterator = null_mut();

	// SAFETY: ExternCContext::new asserts ctx.ctx is non-null and the host keeps the ExternCContextRaw valid
	// for the whole guest call; the group array holds CELL_SCAN_PAIRS slots, the capacity passed with it, and
	// outlives the callback with the length slot. The handle the host opens is passed once to
	// collect_iterator_results, which owns and frees it.
	unsafe {
		let result = ((*ctx.ctx).callbacks.state.take_scanned_cells)(
			ctx.target().0,
			ctx.ctx,
			groups.as_mut_ptr(),
			groups.len(),
			&mut groups_len,
			&mut iterator,
		);

		if result != EXTERN_C_OK {
			return Err(SdkError::Other(format!(
				"host_state_take_scanned_cells failed with code {}",
				result
			)));
		}

		let rows = collect_iterator_results(ctx, iterator)?;
		Ok((groups[..groups_len].iter().map(|group| GroupId::from_bytes(group.bytes)).collect(), rows))
	}
}

/// # Safety
///
/// `ctx.ctx` must point to a live `ExternCContextRaw` whose state callbacks are valid,
/// and `iterator` must be null or an open handle from that context's state
/// scan/range callback that has not yet been freed. This takes ownership of the
/// handle and frees it before returning, so the caller must not free it again.
unsafe fn collect_iterator_results(
	ctx: &ExternCContext,
	iterator: *mut ExternCStateIterator,
) -> Result<Vec<(EncodedKey, EncodedBytes)>, SdkError> {
	if iterator.is_null() {
		Span::current().record("result_count", 0);
		return Ok(Vec::new());
	}

	let empty = ExternCStateSlice {
		ptr: ptr::null(),
		len: 0,
	};
	let mut batch = [ExternCStateEntry {
		key: empty,
		value: empty,
	}; ITERATOR_BATCH_CAP];
	let mut results = Vec::new();

	loop {
		let mut out_len = 0usize;
		// SAFETY: iterator was checked non-null above and is still the open handle this call owns; batch is a
		// live array of ITERATOR_BATCH_CAP entries and out_len a local slot, so the host writes at most
		// ITERATOR_BATCH_CAP entries in bounds.
		let next_result = unsafe {
			((*ctx.ctx).callbacks.state.iterator_next)(
				iterator,
				batch.as_mut_ptr(),
				ITERATOR_BATCH_CAP,
				&mut out_len,
			)
		};

		if next_result != EXTERN_C_OK && next_result != EXTERN_C_END_OF_ITERATION {
			// SAFETY: iterator is the open handle this call owns and has not been freed yet; the return
			// immediately after means it is freed exactly once.
			unsafe { ((*ctx.ctx).callbacks.state.iterator_free)(iterator) };
			return Err(SdkError::Other(format!(
				"host_state_iterator_next failed with code {}",
				next_result
			)));
		}

		for entry in batch.iter().take(out_len) {
			if entry.key.ptr.is_null() || entry.key.len == 0 {
				continue;
			}
			// SAFETY: the host fills out_len entries whose key ptr/len describe initialised bytes owned
			// by the iterator and valid until the next iterator_next or iterator_free, both of which
			// happen after this copy. Null and zero-length keys are skipped above.
			let key_bytes = unsafe { from_raw_parts(entry.key.ptr, entry.key.len) }.to_vec();
			let value = if !entry.value.ptr.is_null() && entry.value.len > 0 {
				// SAFETY: same iterator-owned lifetime contract as the key slice.
				let value_bytes = unsafe { from_raw_parts(entry.value.ptr, entry.value.len) }.to_vec();
				EncodedBytes(CowVec::new(value_bytes))
			} else {
				EncodedBytes(CowVec::new(Vec::new()))
			};
			results.push((EncodedKey::new(key_bytes), value));
		}

		if next_result == EXTERN_C_END_OF_ITERATION {
			break;
		}
	}

	// SAFETY: iterator is the open handle this call owns; the loop only breaks on the path that has not freed it,
	// so this frees it exactly once.
	unsafe { ((*ctx.ctx).callbacks.state.iterator_free)(iterator) };
	Span::current().record("result_count", results.len());
	Ok(results)
}

fn key_refs(keys: &[EncodedKey]) -> Vec<ExternCKeyRef> {
	keys.iter()
		.map(|key| {
			let bytes = key.as_bytes();
			ExternCKeyRef {
				ptr: bytes.as_ptr(),
				len: bytes.len(),
			}
		})
		.collect()
}

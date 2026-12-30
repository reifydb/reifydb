// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeSet, mem::take, sync::Arc};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::interface::operator::OperatorSlice;
use reifydb_model::{
	actors::pending::{Pending, PendingWrite},
	delta::RemoveVisibility,
	interface::catalog::{id::buffer::QueueId, object::ObjectId, storage::StorageId},
	key::{any::TaggedKey, queue::QueueKey},
	return_internal_error,
};
use reifydb_transaction_api::{
	change::{QueueRowInsertion, RowChange},
	commit::DeferredFlowCommit,
};
use reifydb_value::{error::ValueError, util::hex::display as hex_display};
use tracing::instrument;

use crate::commit::committer::{FlowSlice, SliceCommitReply};

pub(crate) type ClassifiedSlice = (usize, SliceCommitReply, OperatorSlice, Vec<bool>);

pub(crate) fn push_if_not_empty(commit: &mut DeferredFlowCommit, operator: OperatorSlice) {
	if operator.is_empty() {
		return;
	}
	commit.push_operator_slice(operator);
}

#[instrument(name = "flow::committer::release_slices", level = "trace", skip_all)]
pub(crate) fn release_slices(slices: Arc<Vec<FlowSlice>>) {
	drop(slices);
}

#[instrument(name = "flow::committer::apply_pending", level = "debug", skip_all)]
pub(crate) fn apply_pending_writes(commit: &mut DeferredFlowCommit, combined: &Pending) -> Result<(), ValueError> {
	let mut writes: Vec<(TaggedKey, &PendingWrite, bool)> = Vec::with_capacity(combined.len());
	let mut known: Vec<(TaggedKey, Option<EncodedBytes>)> = Vec::new();
	let dropped = dropped_queues(commit, combined)?;
	for (encoded, pw) in combined.rows_ordered() {
		let Some(key) = TaggedKey::decode(encoded) else {
			return_internal_error!(
				"flow pending write carries a key no typed key decodes: {}",
				hex_display(encoded.as_ref())
			)
		};
		if !writes_to_dropped_queue(&key, &dropped) {
			if let Some(row) = combined.stored_at(encoded) {
				known.push((key.clone(), row.cloned()));
			}
			writes.push((key, pw, combined.pre_at(encoded) == Some(false)));
		}
	}
	commit.know_stored(known);
	let mut sets: Vec<(TaggedKey, EncodedBytes)> = Vec::new();
	let mut absent: Vec<(TaggedKey, EncodedBytes)> = Vec::new();
	let mut removes: Vec<(TaggedKey, RemoveVisibility)> = Vec::new();
	for (key, pw, known_absent) in writes {
		match pw {
			PendingWrite::Set(value) if known_absent => {
				if !removes.is_empty() {
					commit.remove(take(&mut removes))?;
				}
				if !sets.is_empty() {
					commit.set(take(&mut sets))?;
				}
				absent.push((key, value.clone()));
			}
			PendingWrite::Set(value) => {
				if !removes.is_empty() {
					commit.remove(take(&mut removes))?;
				}
				if !absent.is_empty() {
					commit.set_absent(take(&mut absent))?;
				}
				sets.push((key, value.clone()));
			}
			PendingWrite::Remove {
				announce,
			} => {
				if !sets.is_empty() {
					commit.set(take(&mut sets))?;
				}
				if !absent.is_empty() {
					commit.set_absent(take(&mut absent))?;
				}
				removes.push((key, *announce));
			}
		}
	}
	if !sets.is_empty() {
		commit.set(sets)?;
	}
	if !absent.is_empty() {
		commit.set_absent(absent)?;
	}
	if !removes.is_empty() {
		commit.remove(removes)?;
	}
	commit.track_row_change(&queue_row_changes(combined, &dropped));
	Ok(())
}

fn dropped_queues(commit: &mut DeferredFlowCommit, combined: &Pending) -> Result<BTreeSet<QueueId>, ValueError> {
	let queues: BTreeSet<QueueId> = combined.queue_items().iter().map(|item| item.queue).collect();
	if queues.is_empty() {
		return Ok(BTreeSet::new());
	}
	let keys: Vec<TaggedKey> = queues.iter().map(|queue| QueueKey::new(*queue).into()).collect();
	let found = commit.get(&keys)?;
	Ok(queues.into_iter().zip(found).filter(|(_, row)| row.is_none()).map(|(queue, _)| queue).collect())
}

fn writes_to_dropped_queue(key: &TaggedKey, dropped: &BTreeSet<QueueId>) -> bool {
	match key {
		TaggedKey::Row(key) => matches!(key.storage, StorageId::Queue(queue) if dropped.contains(&queue)),
		TaggedKey::Partition(key) => matches!(key.object, ObjectId::Queue(queue) if dropped.contains(&queue)),
		_ => false,
	}
}

fn queue_row_changes(combined: &Pending, dropped: &BTreeSet<QueueId>) -> Vec<RowChange> {
	combined.queue_items()
		.iter()
		.filter(|item| !dropped.contains(&item.queue))
		.map(|item| {
			RowChange::QueueInsert(QueueRowInsertion {
				queue_id: item.queue,
				partition: item.partition.clone(),
				key_hash: item.key_hash,
				row_number: item.row_number,
				not_before: None,
				encoded: item.encoded.clone(),
			})
		})
		.collect()
}

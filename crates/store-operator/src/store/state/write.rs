// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Cow;
#[cfg(reifydb_assertions)]
use std::collections::BTreeMap;

#[cfg(reifydb_assertions)]
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	interface::{
		catalog::flow::{FlowId, OperatorId},
		operator::FlowCheckpoint,
	},
	key::operator::state::{KeyspaceId, group::GroupId},
};
use reifydb_value::reifydb_assertions;
use reifydb_wal::lsn::Lsn;
use tracing::{instrument, warn};

use crate::{
	error::StoreOperatorError,
	range::RangeSink,
	store::{
		StandardOperatorStore,
		state::{operator_queue_target, posted_rows, run_keys, run_of},
	},
	types::{DropMarker, OperatorWrite},
};
#[cfg(reifydb_assertions)]
use crate::{store::state::verify_group_scope, types::BufferedState};

impl StandardOperatorStore {
	#[instrument(name = "store::operator::apply_batch_with_checkpoints", level = "debug", skip(self, writes, checkpoints, checkpoint_deletes, forgets), fields(write_count = writes.len(), checkpoint_count = checkpoints.len(), forget_count = forgets.len()))]
	pub fn apply_batch_with_checkpoints(
		&self,
		writes: &[OperatorWrite],
		checkpoints: &[(FlowId, FlowCheckpoint)],
		checkpoint_deletes: &[FlowId],
		forgets: &[(OperatorId, GroupId)],
		lsn: Option<Lsn>,
	) -> Result<(), StoreOperatorError> {
		reifydb_assertions! {
			self.verify_classification(writes);
			verify_group_scope(writes);
		}
		let (state, queued) = split_operator_queue_writes(writes);
		{
			let _applying = self.resident.apply_guard();
			self.check_checkpoints(checkpoints)?;
			self.resident.apply_batch_with_checkpoints(
				&state,
				checkpoints,
				checkpoint_deletes,
				forgets,
				lsn,
			);
			self.apply_operator_queue_writes(&queued);
			#[cfg(test)]
			self.write_interlock();
			self.invalidate_read_batch(&state);
		}
		self.occupancy.record(&state);
		Ok(())
	}

	fn apply_operator_queue_writes(&self, writes: &[OperatorQueueWrite<'_>]) {
		let queues = self.resident.operator_queues();
		for write in writes {
			match write.post {
				Some(post) => queues.push(write.operator, write.queue, write.key, post.clone()),
				None => {
					queues.remove(write.operator, write.queue, write.key);
				}
			}
		}
	}

	#[instrument(name = "store::operator::drop_operator", level = "debug", skip(self), fields(operator = operator.0))]
	pub fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError> {
		self.resident.operator_queues().drop_operator(operator);
		self.resident.record_drop(DropMarker::OperatorState(operator));
		self.occupancy.unregister(operator);
		self.range.invalidate_operator(operator);
		Ok(())
	}

	pub fn invalidate_group(&self, operator: OperatorId, group: GroupId) -> Result<(), StoreOperatorError> {
		let occupied = self.occupancy.mask(operator, || self.occupied_keyspaces(operator))?;
		self.range.invalidate_group(operator, group, occupied);
		Ok(())
	}

	#[cfg(reifydb_assertions)]
	fn verify_classification(&self, writes: &[OperatorWrite]) {
		let mut overlay: BTreeMap<(OperatorId, EncodedKey), bool> = BTreeMap::new();
		for write in writes {
			let (operator, key, claimed, exists) = match write {
				OperatorWrite::Insert {
					operator,
					key,
					..
				} => (*operator, key, Some(false), true),
				OperatorWrite::Replace {
					operator,
					key,
					..
				} => (*operator, key, Some(true), true),
				OperatorWrite::Remove {
					operator,
					key,
				} => (*operator, key, None, false),
			};
			let slot = (operator, key.as_encoded().clone());
			if let Some(claimed) = claimed {
				let observed = match overlay.get(&slot) {
					Some(pending) => *pending,
					None => match operator_queue_target(key) {
						Some((queue, suffix)) => self
							.resident
							.operator_queues()
							.contains(operator, queue, suffix),
						None => self.layered_pre_image(operator, key.as_encoded()).is_some(),
					},
				};
				assert_eq!(
					claimed, observed,
					"operator {} classified a write against a pre-image the store does not hold; an \
					 insert over a stored row lets a later remove skip its tombstone, so the row \
					 comes back",
					operator.0
				);
			}
			overlay.insert(slot, exists);
		}
	}

	#[cfg(reifydb_assertions)]
	fn layered_pre_image(&self, operator: OperatorId, key: &EncodedKey) -> Option<EncodedPodRow> {
		match self.resident.lookup_state(operator, key) {
			BufferedState::Row(row) => Some(row),
			BufferedState::Tombstone | BufferedState::Dropped => None,
			BufferedState::Absent => self
				.durable_get(operator, key)
				.expect("operator durable read failed while verifying write classification"),
		}
	}

	#[instrument(name = "store::operator::invalidate_read_batch", level = "trace", skip_all, fields(write_count = writes.len()))]
	fn invalidate_read_batch(&self, writes: &[OperatorWrite]) {
		if self.range.is_absent() {
			return;
		}
		for run in writes.chunk_by(|left, right| run_of(left) == run_of(right)) {
			let (operator, _) = run_of(&run[0]);
			match &run[0] {
				OperatorWrite::Replace {
					..
				} => self.range.overwrite_run(operator, &posted_rows(run)),
				OperatorWrite::Insert {
					..
				} => self.range.insert_run(operator, &posted_rows(run)),
				OperatorWrite::Remove {
					..
				} => self.range.mark_deleted_run(operator, &run_keys(run)),
			}
		}
	}
}

struct OperatorQueueWrite<'a> {
	operator: OperatorId,
	queue: KeyspaceId,
	key: &'a [u8],
	post: Option<&'a EncodedPodRow>,
}

fn split_operator_queue_writes(writes: &[OperatorWrite]) -> (Cow<'_, [OperatorWrite]>, Vec<OperatorQueueWrite<'_>>) {
	let mut queued = Vec::new();
	let mut state = Vec::new();
	for write in writes {
		let (operator, key, post) = match write {
			OperatorWrite::Insert {
				operator,
				key,
				post,
			}
			| OperatorWrite::Replace {
				operator,
				key,
				post,
			} => (*operator, key, Some(post)),
			OperatorWrite::Remove {
				operator,
				key,
			} => (*operator, key, None),
		};
		match operator_queue_target(key) {
			Some((queue, key)) => queued.push(OperatorQueueWrite {
				operator,
				queue,
				key,
				post,
			}),
			None => state.push(write),
		}
	}
	if queued.is_empty() {
		return (Cow::Borrowed(writes), queued);
	}
	(Cow::Owned(state.into_iter().cloned().collect()), queued)
}

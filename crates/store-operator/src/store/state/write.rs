// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_assertions)]
use std::collections::BTreeMap;

#[cfg(reifydb_assertions)]
use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	interface::{
		catalog::flow::{FlowId, OperatorId},
		operator::FlowCheckpoint,
	},
	key::operator::state::group::GroupId,
};
#[cfg(reifydb_assertions)]
use reifydb_value::byte_size::ByteSize;
use reifydb_value::reifydb_assertions;
use reifydb_wal::lsn::Lsn;
use tracing::{instrument, warn};

use crate::{
	error::StoreOperatorError,
	range::RangeSink,
	store::{
		StandardOperatorStore,
		state::{posted_rows, run_keys, run_of},
	},
	types::{DropMarker, OperatorWrite},
};
#[cfg(reifydb_assertions)]
use crate::{
	store::state::{value_bytes, verify_group_scope},
	types::{BufferedState, LayeredPre},
};

impl StandardOperatorStore {
	#[instrument(name = "store::operator::apply_batch_with_checkpoints", level = "debug", skip(self, writes, checkpoints, checkpoint_deletes), fields(write_count = writes.len(), checkpoint_count = checkpoints.len()))]
	pub fn apply_batch_with_checkpoints(
		&self,
		writes: &[OperatorWrite],
		checkpoints: &[(FlowId, FlowCheckpoint)],
		checkpoint_deletes: &[FlowId],
		lsn: Option<Lsn>,
	) -> Result<(), StoreOperatorError> {
		reifydb_assertions! {
			self.verify_classification(writes);
			verify_group_scope(writes);
		}
		{
			let _flushing = self.resident.flush_guard();
			self.check_checkpoints(checkpoints)?;
			self.resident.apply_batch_with_checkpoints(writes, checkpoints, checkpoint_deletes, lsn);
			#[cfg(test)]
			self.write_interlock();
			self.invalidate_read_batch(writes);
		}
		self.occupancy.record(writes);
		self.census.record(writes);
		Ok(())
	}

	#[instrument(name = "store::operator::drop_operator", level = "debug", skip(self), fields(operator = operator.0))]
	pub fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError> {
		self.resident.record_drop(DropMarker::OperatorState(operator));
		self.occupancy.unregister(operator);
		self.census.unregister(operator);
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
		let mut overlay: BTreeMap<(OperatorId, EncodedKey), Option<ByteSize>> = BTreeMap::new();
		for write in writes {
			let (operator, key, claimed, post) = match write {
				OperatorWrite::Insert {
					operator,
					key,
					post,
				} => (*operator, key, Some(None), Some(post)),
				OperatorWrite::Replace {
					operator,
					key,
					pre_value_bytes,
					post,
				} => (*operator, key, Some(Some(*pre_value_bytes)), Some(post)),
				OperatorWrite::Remove {
					operator,
					key,
					pre,
				} => (
					*operator,
					key,
					match pre {
						LayeredPre::Absent => Some(None),
						LayeredPre::Present(bytes) => Some(Some(*bytes)),
					},
					None,
				),
			};
			let slot = (operator, key.as_encoded().clone());
			let observed = match overlay.get(&slot) {
				Some(pending) => *pending,
				None => self.layered_pre_image(operator, key.as_encoded()).map(|row| value_bytes(&row)),
			};
			if let Some(claimed) = claimed {
				assert_eq!(
					claimed, observed,
					"operator {} classified a write against a pre-image the store does not hold; the \
					 census is delta arithmetic over that claim, so a wrong one drifts the bucket \
					 until the next restart",
					operator.0
				);
			}
			overlay.insert(slot, post.map(value_bytes));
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

	#[instrument(name = "store::operator::invalidate_read_batch", level = "debug", skip_all, fields(write_count = writes.len()))]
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

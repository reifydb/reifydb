// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Borrow, sync::Arc};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::flow::{FlowId, OperatorId},
		operator::FlowCheckpoint,
	},
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
	metrics::collect::MetricsCollector,
};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_value::byte_size::ByteSize;
use reifydb_wal::lsn::Lsn;

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use crate::types::{DropMarker, StagedWrite};
use crate::{
	error::StoreOperatorError,
	persistent::{Apply, Checkpoint, Enumerate, Fetch, Measure, Page, Persistent, PersistentTier},
	types::{Applied, FlushBatch, OperatorBatch},
};

impl Persistent for PersistentTier {
	fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		match self {
			PersistentTier::Absent => Vec::new(),
			PersistentTier::Memory(memory) => Persistent::metrics_collectors(memory),
			PersistentTier::Testing(testing) => Persistent::metrics_collectors(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.metrics_collectors(),
		}
	}

	fn is_absent(&self) -> bool {
		matches!(self, Self::Absent)
	}
}

impl Fetch for PersistentTier {
	fn get<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(vec![None; keys.len()]),
			PersistentTier::Memory(memory) => Fetch::get(memory, operator, keys),
			PersistentTier::Testing(testing) => Fetch::get(testing, operator, keys),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let refs: Vec<&EncodedKey> = keys.iter().map(|key| key.borrow().as_encoded()).collect();
				storage.get(operator, &refs)
			}
		}
	}
}

impl Page for PersistentTier {
	fn range_batch(
		&self,
		operator: OperatorId,
		range: EncodedKeyRange,
		batch: u64,
		occupied: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(OperatorBatch::empty()),
			PersistentTier::Memory(memory) => Page::range_batch(memory, operator, range, batch, occupied),
			PersistentTier::Testing(testing) => {
				Page::range_batch(testing, operator, range, batch, occupied)
			}
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.range_batch(operator, range, batch),
		}
	}

	fn last_batch(
		&self,
		operator: OperatorId,
		range: EncodedKeyRange,
		batch: u64,
		occupied: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(OperatorBatch::empty()),
			PersistentTier::Memory(memory) => Page::last_batch(memory, operator, range, batch, occupied),
			PersistentTier::Testing(testing) => Page::last_batch(testing, operator, range, batch, occupied),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.last_batch(operator, range, batch),
		}
	}

	fn group_page_after(
		&self,
		operator: OperatorId,
		groups: &[GroupId],
		after: Option<&EncodedKey>,
		batch: u64,
		mask: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(OperatorBatch::empty()),
			PersistentTier::Memory(memory) => {
				Page::group_page_after(memory, operator, groups, after, batch, mask)
			}
			PersistentTier::Testing(testing) => {
				Page::group_page_after(testing, operator, groups, after, batch, mask)
			}
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.group_page_after(operator, groups, after, batch, mask),
		}
	}
}

impl Measure for PersistentTier {
	fn state_exists<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<bool>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(vec![false; keys.len()]),
			PersistentTier::Memory(memory) => Measure::state_exists(memory, operator, keys),
			PersistentTier::Testing(testing) => Measure::state_exists(testing, operator, keys),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let refs: Vec<&EncodedKey> = keys.iter().map(|key| key.borrow().as_encoded()).collect();
				storage.state_exists(operator, &refs)
			}
		}
	}
}

impl Enumerate for PersistentTier {
	fn operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(Vec::new()),
			PersistentTier::Memory(memory) => Enumerate::operators(memory),
			PersistentTier::Testing(testing) => Enumerate::operators(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.occupied_operators(),
		}
	}

	fn keyspaces(&self, operator: OperatorId) -> Result<Vec<KeyspaceId>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(Vec::new()),
			PersistentTier::Memory(memory) => Enumerate::keyspaces(memory, operator),
			PersistentTier::Testing(testing) => Enumerate::keyspaces(testing, operator),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.occupied_keyspaces(operator),
		}
	}
}

impl Checkpoint for PersistentTier {
	fn checkpoint_get(&self, flow: FlowId) -> Result<Option<FlowCheckpoint>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(None),
			PersistentTier::Memory(memory) => Checkpoint::checkpoint_get(memory, flow),
			PersistentTier::Testing(testing) => Checkpoint::checkpoint_get(testing, flow),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.checkpoint_get(flow),
		}
	}

	fn checkpoint_set(&self, flow: FlowId, checkpoint: FlowCheckpoint) -> Result<(), StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(()),
			PersistentTier::Memory(memory) => Checkpoint::checkpoint_set(memory, flow, checkpoint),
			PersistentTier::Testing(testing) => Checkpoint::checkpoint_set(testing, flow, checkpoint),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let mut batch = FlushBatch::default();
				batch.checkpoints.insert(flow, Some(checkpoint));
				storage.flush_batch(&batch);
				Ok(())
			}
		}
	}

	fn checkpoint_remove(&self, flow: FlowId) -> Result<(), StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(()),
			PersistentTier::Memory(memory) => Checkpoint::checkpoint_remove(memory, flow),
			PersistentTier::Testing(testing) => Checkpoint::checkpoint_remove(testing, flow),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let mut batch = FlushBatch::default();
				batch.checkpoints.insert(flow, None);
				storage.flush_batch(&batch);
				Ok(())
			}
		}
	}

	fn lowest_checkpoint(&self) -> Result<Option<CommitVersion>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(None),
			PersistentTier::Memory(memory) => Checkpoint::lowest_checkpoint(memory),
			PersistentTier::Testing(testing) => Checkpoint::lowest_checkpoint(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.lowest_checkpoint(),
		}
	}

	fn lowest_checkpoint_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(None),
			PersistentTier::Memory(memory) => Checkpoint::lowest_checkpoint_lsn(memory),
			PersistentTier::Testing(testing) => Checkpoint::lowest_checkpoint_lsn(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.lowest_checkpoint_lsn(),
		}
	}

	fn checkpoint_list(&self) -> Result<Vec<FlowId>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(Vec::new()),
			PersistentTier::Memory(memory) => Checkpoint::checkpoint_list(memory),
			PersistentTier::Testing(testing) => Checkpoint::checkpoint_list(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.checkpoint_list(),
		}
	}
}

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
fn written_bytes(batch: &FlushBatch) -> ByteSize {
	let total: u64 = batch
		.writes
		.iter()
		.filter_map(|(_, key, write)| match write {
			StagedWrite::Set(row) => Some(key.as_slice().len() as u64 + row.len() as u64),
			StagedWrite::Remove => None,
		})
		.sum();
	ByteSize::from_bytes(total)
}

impl PersistentTier {
	pub fn forgets_groups(&self) -> bool {
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if matches!(self, Self::Sqlite(_)) {
			return true;
		}
		false
	}
}

impl Apply for PersistentTier {
	fn apply(&self, batch: &FlushBatch) -> Result<Applied, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(Applied::default()),
			PersistentTier::Memory(memory) => Apply::apply(memory, batch),
			PersistentTier::Testing(testing) => Apply::apply(testing, batch),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let rows = batch.writes.len();
				let bytes = written_bytes(batch);
				storage.flush_batch(batch);
				Ok(Applied {
					rows,
					bytes,
				})
			}
		}
	}

	fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(()),
			PersistentTier::Memory(memory) => Apply::drop_operator(memory, operator),
			PersistentTier::Testing(testing) => Apply::drop_operator(testing, operator),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let mut batch = FlushBatch::default();
				batch.drops.push(DropMarker::OperatorState(operator));
				storage.flush_batch(&batch);
				Ok(())
			}
		}
	}
}

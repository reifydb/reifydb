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
use reifydb_wal::lsn::Lsn;

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use crate::types::DropMarker;
use crate::{
	error::StoreOperatorError,
	persistent::{Apply, Checkpoint, Enumerate, Fetch, Measure, Page, Persistent, PersistentTier},
	types::{FlushBatch, OperatorBatch},
};

impl Persistent for PersistentTier {
	fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		match self {
			PersistentTier::Absent => Vec::new(),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Persistent::metrics_collectors(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.metrics_collectors(),
		}
	}

	fn is_absent(&self) -> bool {
		matches!(self, Self::Absent)
	}
}

#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
impl Fetch for PersistentTier {
	fn get<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(vec![None; keys.len()]),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Fetch::get(testing, operator, keys),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let refs: Vec<&EncodedKey> = keys.iter().map(|key| key.borrow().as_encoded()).collect();
				storage.get(operator, &refs)
			}
		}
	}
}

#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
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
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Page::range_batch(testing, operator, range, batch, occupied),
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
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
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
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Page::group_page_after(testing, operator, groups, after, batch, mask),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.group_page_after(operator, groups, after, batch, mask),
		}
	}
}

#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
impl Measure for PersistentTier {
	fn state_exists<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<bool>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(vec![false; keys.len()]),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Measure::state_exists(testing, operator, keys),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let refs: Vec<&EncodedKey> = keys.iter().map(|key| key.borrow().as_encoded()).collect();
				storage.state_exists(operator, &refs)
			}
		}
	}
}

#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
impl Enumerate for PersistentTier {
	fn operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(Vec::new()),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Enumerate::operators(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.occupied_operators(),
		}
	}

	fn keyspaces(&self, operator: OperatorId) -> Result<Vec<KeyspaceId>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(Vec::new()),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Enumerate::keyspaces(testing, operator),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.occupied_keyspaces(operator),
		}
	}
}

#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
impl Checkpoint for PersistentTier {
	fn checkpoint_get(&self, flow: FlowId) -> Result<Option<FlowCheckpoint>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(None),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Checkpoint::checkpoint_get(testing, flow),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.checkpoint_get(flow),
		}
	}

	fn checkpoint_set(&self, flow: FlowId, checkpoint: FlowCheckpoint) -> Result<(), StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(()),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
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
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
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
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Checkpoint::lowest_checkpoint(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.lowest_checkpoint(),
		}
	}

	fn lowest_checkpoint_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(None),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Checkpoint::lowest_checkpoint_lsn(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.lowest_checkpoint_lsn(),
		}
	}

	fn checkpoint_list(&self) -> Result<Vec<FlowId>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(Vec::new()),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Checkpoint::checkpoint_list(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.checkpoint_list(),
		}
	}
}

impl PersistentTier {
	pub fn forgets_groups(&self) -> bool {
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if let PersistentTier::Testing(testing) = self {
			return testing.durable().tier().forgets_groups();
		}
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if matches!(self, Self::Sqlite(_)) {
			return true;
		}
		false
	}
}

#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
impl Apply for PersistentTier {
	fn apply(&self, batch: &FlushBatch) -> Result<(), StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(()),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => Apply::apply(testing, batch),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				storage.flush_batch(batch);
				Ok(())
			}
		}
	}

	fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(()),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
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

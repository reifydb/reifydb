// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub mod filter;
pub mod memory;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub mod sqlite;
pub mod testing;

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
use reifydb_runtime::shutdown::Shutdown;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_sqlite::{SqliteConfig, SqliteTempPathGuard};
use reifydb_store::metrics::PageCacheMetrics;
use reifydb_value::{byte_size::ByteSize, error::ValueError};
use reifydb_wal::lsn::Lsn;

use crate::{
	error::StoreOperatorError,
	persistent::{
		memory::MemoryPersistent,
		testing::{PersistentHooks, TestingPersistent},
	},
	types::{Applied, FlushBatch, OperatorBatch, OperatorStateCensus},
};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use crate::{
	persistent::sqlite::SqlitePersistent,
	types::{DropMarker, StagedWrite},
};

#[derive(Clone)]
pub enum PersistentTier {
	Absent,
	Memory(MemoryPersistent),
	Testing(TestingPersistent),
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	Sqlite(SqlitePersistent),
}

impl PersistentTier {
	pub fn memory() -> Self {
		PersistentTier::Memory(MemoryPersistent::new())
	}

	pub fn testing(hooks: Arc<dyn PersistentHooks>) -> Self {
		PersistentTier::Testing(TestingPersistent::new(hooks))
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub fn sqlite(config: SqliteConfig) -> Self {
		PersistentTier::Sqlite(SqlitePersistent::new(config))
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub fn sqlite_in_memory() -> (Self, SqliteTempPathGuard) {
		let (storage, guard) = SqlitePersistent::in_memory();
		(PersistentTier::Sqlite(storage), guard)
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub fn sqlite_storage(&self) -> Option<&SqlitePersistent> {
		match self {
			PersistentTier::Sqlite(storage) => Some(storage),
			_ => None,
		}
	}

	pub fn saved_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		match self {
			PersistentTier::Absent | PersistentTier::Memory(_) | PersistentTier::Testing(_) => Ok(None),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.saved_lsn(),
		}
	}

	pub fn page_cache_metrics(&self) -> Option<PageCacheMetrics> {
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if let PersistentTier::Sqlite(storage) = self {
			return Some(storage.page_cache_metrics());
		}
		None
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub fn state_keys_after(
		&self,
		operator: OperatorId,
		keyspace: KeyspaceId,
		after: Option<&EncodedKey>,
		limit: u64,
	) -> Result<Vec<EncodedKey>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(Vec::new()),
			PersistentTier::Memory(storage) => {
				Ok(storage.state_keys_after(operator, keyspace, after, limit))
			}
			PersistentTier::Testing(storage) => {
				Ok(storage.state_keys_after(operator, keyspace, after, limit))
			}
			PersistentTier::Sqlite(storage) => storage.state_keys_after(operator, keyspace, after, limit),
		}
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub fn set_checkpoint_threshold(&self, frames: u32) {
		if let PersistentTier::Sqlite(storage) = self {
			storage.set_checkpoint_threshold(frames);
		}
	}

	#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
	pub fn set_checkpoint_threshold(&self, _frames: u32) {}
}

impl Shutdown for PersistentTier {
	fn shutdown(&self) -> Result<(), ValueError> {
		match self {
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.shutdown(),
			_ => Ok(()),
		}
	}
}

pub trait Persistent: Clone + Send + Sync + 'static {
	fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>>;

	fn is_absent(&self) -> bool {
		false
	}
}

pub trait Fetch: Persistent {
	fn get<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError>;
}

pub trait Page: Persistent {
	fn range_batch(
		&self,
		operator: OperatorId,
		range: EncodedKeyRange,
		batch: u64,
		occupied: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError>;

	fn last_batch(
		&self,
		operator: OperatorId,
		range: EncodedKeyRange,
		batch: u64,
		occupied: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError>;

	fn group_page_after(
		&self,
		operator: OperatorId,
		groups: &[GroupId],
		after: Option<&EncodedKey>,
		batch: u64,
		mask: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError>;
}

pub trait Measure: Persistent {
	fn state_sizes<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<Option<ByteSize>>, StoreOperatorError>;

	fn bytes(&self, operator: OperatorId) -> Result<ByteSize, StoreOperatorError>;
}

pub trait Enumerate: Persistent {
	fn census(&self) -> Result<Vec<OperatorStateCensus>, StoreOperatorError>;

	fn operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError>;

	fn keyspaces(&self, operator: OperatorId) -> Result<Vec<KeyspaceId>, StoreOperatorError>;
}

pub trait Checkpoint: Persistent {
	fn checkpoint_get(&self, flow: FlowId) -> Result<Option<FlowCheckpoint>, StoreOperatorError>;

	fn checkpoint_set(&self, flow: FlowId, checkpoint: FlowCheckpoint) -> Result<(), StoreOperatorError>;

	fn checkpoint_remove(&self, flow: FlowId) -> Result<(), StoreOperatorError>;

	fn lowest_checkpoint(&self) -> Result<Option<CommitVersion>, StoreOperatorError>;

	fn lowest_checkpoint_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError>;

	fn checkpoint_list(&self) -> Result<Vec<FlowId>, StoreOperatorError>;
}

pub trait Apply: Persistent {
	fn apply(&self, batch: &FlushBatch) -> Result<Applied, StoreOperatorError>;

	fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError>;
}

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
	fn state_sizes<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<Option<ByteSize>>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(vec![None; keys.len()]),
			PersistentTier::Memory(memory) => Measure::state_sizes(memory, operator, keys),
			PersistentTier::Testing(testing) => Measure::state_sizes(testing, operator, keys),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => {
				let refs: Vec<&EncodedKey> = keys.iter().map(|key| key.borrow().as_encoded()).collect();
				storage.state_sizes(operator, &refs)
			}
		}
	}

	fn bytes(&self, operator: OperatorId) -> Result<ByteSize, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(ByteSize::ZERO),
			PersistentTier::Memory(memory) => Measure::bytes(memory, operator),
			PersistentTier::Testing(testing) => Measure::bytes(testing, operator),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.bytes(operator),
		}
	}
}

impl Enumerate for PersistentTier {
	fn census(&self) -> Result<Vec<OperatorStateCensus>, StoreOperatorError> {
		match self {
			PersistentTier::Absent => Ok(Vec::new()),
			PersistentTier::Memory(memory) => Enumerate::census(memory),
			PersistentTier::Testing(testing) => Enumerate::census(testing),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.census(),
		}
	}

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
				let forgotten = storage.flush_batch(batch);
				Ok(Applied {
					rows,
					bytes,
					forgotten,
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

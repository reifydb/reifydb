// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub mod filter;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub(crate) mod size;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub mod sqlite;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub mod testing;
mod tier;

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
use reifydb_value::error::ValueError;
use reifydb_wal::lsn::Lsn;

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use crate::persistent::{
	sqlite::SqlitePersistent,
	testing::{PersistentHooks, TestingPersistent},
};
use crate::{
	error::StoreOperatorError,
	types::{FlushBatch, OperatorBatch},
};

#[derive(Clone)]
pub enum PersistentTier {
	Absent,
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	Testing(TestingPersistent),
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	Sqlite(SqlitePersistent),
}

impl PersistentTier {
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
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
			PersistentTier::Absent => Ok(None),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => testing.durable().tier().saved_lsn(),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.saved_lsn(),
		}
	}

	#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
	pub fn load_operator_queues(&self, each: &mut dyn FnMut(OperatorId, KeyspaceId, &[u8], EncodedPodRow)) {
		match self {
			PersistentTier::Absent => {}
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => testing.durable().tier().load_operator_queues(each),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.load_operator_queues(each),
		}
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub fn estimated_rows(&self) -> Option<u64> {
		match self {
			PersistentTier::Testing(testing) => testing.durable().tier().estimated_rows(),
			_ => self.sqlite_storage().map(SqlitePersistent::estimated_rows),
		}
	}

	pub fn page_cache_metrics(&self) -> Option<PageCacheMetrics> {
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if let PersistentTier::Testing(testing) = self {
			return testing.durable().tier().page_cache_metrics();
		}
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
			PersistentTier::Testing(storage) => storage.state_keys_after(operator, keyspace, after, limit),
			PersistentTier::Sqlite(storage) => storage.state_keys_after(operator, keyspace, after, limit),
		}
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub fn set_checkpoint_threshold(&self, frames: u32) {
		match self {
			PersistentTier::Testing(testing) => testing.durable().tier().set_checkpoint_threshold(frames),
			PersistentTier::Sqlite(storage) => storage.set_checkpoint_threshold(frames),
			PersistentTier::Absent => {}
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
	fn state_exists<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<bool>, StoreOperatorError>;
}

pub trait Enumerate: Persistent {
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
	fn apply(&self, batch: &FlushBatch) -> Result<(), StoreOperatorError>;

	fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError>;
}

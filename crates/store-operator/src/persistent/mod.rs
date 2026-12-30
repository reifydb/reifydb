// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub mod sqlite;
#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
pub mod testing;
mod tier;

use std::{borrow::Borrow, sync::Arc};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_core::{interface::operator::FlowCheckpoint, wal::lsn::Lsn};
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::flow::{FlowId, OperatorId},
	key::operator::state::{GroupStateKey, KeyspaceId},
	metrics::{collect::MetricsCollector, page_cache::PageCacheMetrics},
};
use reifydb_runtime::shutdown::Shutdown;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_sqlite::{SqliteConfig, SqliteTempPathGuard};
use reifydb_store_api::operator::{
	error::StoreOperatorError,
	types::{OperatorBatch, Scan},
};
use reifydb_value::error::ValueError;

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use crate::persistent::sqlite::SqlitePersistent;
#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
use crate::persistent::testing::{PersistentHooks, TestingPersistent};
use crate::types::FlushBatch;

#[derive(Clone)]
pub enum PersistentTier {
	#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
	Testing(TestingPersistent),
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	Sqlite(SqlitePersistent),
}

impl PersistentTier {
	#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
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

	pub fn saved_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => testing.durable().tier().saved_lsn(),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.saved_lsn(),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}

	#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
	pub fn load_operator_queues(&self, each: &mut dyn FnMut(OperatorId, KeyspaceId, &[u8], EncodedPodRow)) {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => testing.durable().tier().load_operator_queues(each),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => storage.load_operator_queues(each),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}

	pub fn page_cache_metrics(&self) -> Option<PageCacheMetrics> {
		match self {
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => testing.durable().tier().page_cache_metrics(),
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Sqlite(storage) => Some(storage.page_cache_metrics()),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub fn set_checkpoint_threshold(&self, frames: u32) {
		match self {
			#[cfg(any(test, feature = "testing"))]
			PersistentTier::Testing(testing) => testing.durable().tier().set_checkpoint_threshold(frames),
			PersistentTier::Sqlite(storage) => storage.set_checkpoint_threshold(frames),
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
			#[cfg(all(any(test, feature = "testing"), feature = "sqlite", not(target_arch = "wasm32")))]
			PersistentTier::Testing(testing) => testing.durable().tier().shutdown(),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => match *self {},
		}
	}
}

pub trait Persistent: Clone + Send + Sync + 'static {
	fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>>;
}

pub trait Fetch: Persistent {
	fn get<Q: Borrow<GroupStateKey>>(
		&self,
		operator: OperatorId,
		keys: &[Q],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError>;
}

pub trait Page: Persistent {
	fn ranges_batch(
		&self,
		operator: OperatorId,
		ranges: &[EncodedKeyRange],
		after: Option<&EncodedKey>,
		limit: u64,
		scan: Scan,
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

	fn state_keys(
		&self,
		operator: OperatorId,
		after: Option<&EncodedKey>,
		limit: usize,
	) -> Result<Vec<EncodedKey>, StoreOperatorError>;

	fn state_key_count(&self, operator: OperatorId) -> Result<u64, StoreOperatorError>;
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

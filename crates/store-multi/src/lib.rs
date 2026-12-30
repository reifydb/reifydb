// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

use reifydb_model::interface::version::{ComponentType, HasVersion, SystemVersion};

pub mod cache;
pub mod filter;
pub mod flush;
pub mod tier;

pub mod config;
pub mod store;
#[cfg(feature = "testing")]
pub mod testing;

use std::{collections::HashMap, ops::Bound, sync::Arc};

use config::{CommitStoreConfig, MultiStoreConfig};
use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_core::interface::store::{
	MultiVersionCommit, MultiVersionGet, MultiVersionGetPrevious, MultiVersionRow, MultiVersionStore, WalCheckpoint,
};
use reifydb_filter::adaptive::FilterMetrics;
use reifydb_model::{
	common::CommitVersion,
	delta::Delta,
	interface::catalog::storage::StorageId,
	key::{
		any::TaggedKey,
		row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
	},
	metrics::{collect::MetricsCollector, page_cache::PageCacheMetrics},
};
use reifydb_runtime::{
	actor::system::ActorSpawner,
	context::{clock::Clock, transaction::TransactionContext},
	shutdown::Shutdown,
};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_store_commit::{
	MultiVersionScope, TierBatch, VersionedGetResult,
	store::{CommitStore, MultiCommitMetrics},
};
use reifydb_value::{error::ValueError, util::cowvec::CowVec, value::partition::Partition};
use store::{MultiObjectSize, MultiPersistentProbeMetrics, StandardMultiStore};
use tier::{point::MultiPointShardMetrics, range::MultiRangeShardMetrics};

pub mod memory {}
pub mod sqlite {}

pub struct MultiStoreVersion;

impl HasVersion for MultiStoreVersion {
	fn version(&self) -> SystemVersion {
		SystemVersion {
			name: env!("CARGO_PKG_NAME")
				.strip_prefix("reifydb-")
				.unwrap_or(env!("CARGO_PKG_NAME"))
				.to_string(),
			version: env!("CARGO_PKG_VERSION").to_string(),
			description: "Multi-version storage for OLTP operations with MVCC support".to_string(),
			r#type: ComponentType::Module,
		}
	}
}

#[repr(u8)]
#[derive(Clone)]
pub enum MultiStore {
	Standard(StandardMultiStore) = 0,
}

impl MultiStore {
	pub fn standard(config: MultiStoreConfig) -> Self {
		MultiStore::Standard(StandardMultiStore::new(config).unwrap())
	}
}

impl MultiStore {
	pub fn testing_memory() -> Self {
		MultiStore::Standard(StandardMultiStore::testing_memory())
	}

	pub fn testing_memory_on(spawner: ActorSpawner, clock: Clock) -> Self {
		MultiStore::Standard(StandardMultiStore::testing_memory_on(spawner, clock))
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub fn testing_memory_with_persistent_sqlite() -> (Self, SqliteTempPathGuard) {
		let (store, guard) = StandardMultiStore::testing_memory_with_persistent_sqlite();
		(MultiStore::Standard(store), guard)
	}

	pub fn flush_pending_blocking(&self) {
		match self {
			MultiStore::Standard(store) => store.flush_pending_blocking(),
		}
	}

	pub fn flush_all_blocking(&self) {
		match self {
			MultiStore::Standard(store) => store.flush_all_blocking(),
		}
	}

	pub fn flush_below_blocking(&self, cutoff: CommitVersion) {
		match self {
			MultiStore::Standard(store) => store.flush_below_blocking(cutoff),
		}
	}

	pub fn commit(&self) -> &CommitStore {
		match self {
			MultiStore::Standard(store) => store.commit(),
		}
	}

	pub fn is_persistent(&self, key: &TaggedKey) -> bool {
		match self {
			MultiStore::Standard(store) => store.is_persistent(key),
		}
	}

	pub fn set_wal_checkpoint(&self, checkpoint: Arc<dyn WalCheckpoint>) {
		match self {
			MultiStore::Standard(store) => store.set_wal_checkpoint(checkpoint),
		}
	}

	pub fn wal_checkpoint(&self) -> Option<Arc<dyn WalCheckpoint>> {
		match self {
			MultiStore::Standard(store) => store.wal_checkpoint(),
		}
	}

	pub fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		match self {
			MultiStore::Standard(store) => store.metrics_collectors(),
		}
	}

	pub fn range_shard_metrics(&self) -> Vec<MultiRangeShardMetrics> {
		match self {
			MultiStore::Standard(store) => store.range_shard_metrics(),
		}
	}

	pub fn point_shard_metrics(&self) -> Vec<MultiPointShardMetrics> {
		match self {
			MultiStore::Standard(store) => store.point_shard_metrics(),
		}
	}

	pub fn commit_metrics(&self) -> MultiCommitMetrics {
		match self {
			MultiStore::Standard(store) => store.commit_metrics(),
		}
	}

	pub fn object_sizes(&self) -> Vec<MultiObjectSize> {
		match self {
			MultiStore::Standard(store) => store.object_sizes(),
		}
	}

	pub fn persistent_page_cache_metrics(&self) -> Option<PageCacheMetrics> {
		match self {
			MultiStore::Standard(store) => store.persistent_page_cache_metrics(),
		}
	}

	pub fn persistent_probe_metrics(&self) -> Option<MultiPersistentProbeMetrics> {
		match self {
			MultiStore::Standard(store) => store.persistent_probe_metrics(),
		}
	}

	pub fn persistent_filter_metrics(&self) -> Option<FilterMetrics> {
		match self {
			MultiStore::Standard(store) => store.persistent_filter_metrics(),
		}
	}

	pub fn persistent(&self) -> Option<&tier::persistent::MultiPersistentTier> {
		match self {
			MultiStore::Standard(store) => store.persistent(),
		}
	}

	pub fn clear_flush_floor(&self) {
		match self {
			MultiStore::Standard(store) => store.clear_flush_floor(),
		}
	}
}

impl Shutdown for MultiStore {
	fn shutdown(&self) -> Result<(), ValueError> {
		match self {
			MultiStore::Standard(store) => store.shutdown(),
		}
	}
}

impl MultiVersionGet for MultiStore {
	#[inline]
	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		version: CommitVersion,
	) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		match self {
			MultiStore::Standard(store) => MultiVersionGet::get(store, ctx, keys, version),
		}
	}
}

impl MultiStore {
	pub fn prepare_commit(&self, deltas: &CowVec<Delta>) -> TierBatch {
		match self {
			MultiStore::Standard(store) => store.prepare_commit(deltas),
		}
	}

	pub fn commit_prepared(&self, batches: TierBatch, version: CommitVersion) -> Result<(), ValueError> {
		match self {
			MultiStore::Standard(store) => store.commit_prepared(batches, version),
		}
	}
}

impl MultiVersionCommit for MultiStore {
	#[inline]
	fn commit(&self, deltas: CowVec<Delta>, version: CommitVersion) -> Result<(), ValueError> {
		match self {
			MultiStore::Standard(store) => MultiVersionCommit::commit(store, deltas, version),
		}
	}
}

impl MultiVersionGetPrevious for MultiStore {
	#[inline]
	fn get_previous(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		before_version: CommitVersion,
	) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		match self {
			MultiStore::Standard(store) => store.get_previous(ctx, keys, before_version),
		}
	}
}

pub type MultiVersionRangeIterator<'a> =
	Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + 'a>;
pub type MultiVersionRowRangeIterator<'a> =
	Box<dyn Iterator<Item = Result<MultiVersionRow<StorageRowKey>, ValueError>> + Send + 'a>;
pub type MultiVersionPartitionedRowRangeIterator<'a> =
	Box<dyn Iterator<Item = Result<MultiVersionRow<StoragePartitionedRowKey>, ValueError>> + Send + 'a>;

impl MultiStore {
	pub fn range(
		&self,
		ctx: &Arc<TransactionContext>,
		range: EncodedKeyRange,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionRangeIterator<'_> {
		match self {
			MultiStore::Standard(store) => Box::new(store.range(ctx, range, scope, batch_size)),
		}
	}

	pub fn range_row(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionRowRangeIterator<'_> {
		match self {
			MultiStore::Standard(store) => {
				Box::new(store.range_row(ctx, storage, start, end, scope, batch_size))
			}
		}
	}

	pub fn range_partitioned_row(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StoragePartitionedRowKey>,
		end: Bound<StoragePartitionedRowKey>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionPartitionedRowRangeIterator<'_> {
		match self {
			MultiStore::Standard(store) => {
				Box::new(store.range_partitioned_row(ctx, storage, start, end, scope, batch_size))
			}
		}
	}

	pub fn newest_partitioned_rows(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		partitions: &[Partition],
		scope: MultiVersionScope,
	) -> Result<Vec<Option<MultiVersionRow<StoragePartitionedRowKey>>>, ValueError> {
		match self {
			MultiStore::Standard(store) => store.newest_partitioned_rows(ctx, storage, partitions, scope),
		}
	}

	pub fn range_persistence(
		&self,
		ctx: &Arc<TransactionContext>,
		range: EncodedKeyRange,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionRangeIterator<'_> {
		match self {
			MultiStore::Standard(store) => Box::new(store.range_persistence(ctx, range, scope, batch_size)),
		}
	}

	pub fn range_rev(
		&self,
		ctx: &Arc<TransactionContext>,
		range: EncodedKeyRange,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionRangeIterator<'_> {
		match self {
			MultiStore::Standard(store) => Box::new(store.range_rev(ctx, range, scope, batch_size)),
		}
	}

	pub fn range_rev_persistence(
		&self,
		ctx: &Arc<TransactionContext>,
		range: EncodedKeyRange,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionRangeIterator<'_> {
		match self {
			MultiStore::Standard(store) => {
				Box::new(store.range_rev_persistence(ctx, range, scope, batch_size))
			}
		}
	}

	pub fn get_versioned(
		&self,
		ctx: &TransactionContext,
		keys: &[EncodedKey],
		version: CommitVersion,
	) -> Result<HashMap<EncodedKey, VersionedGetResult>, ValueError> {
		match self {
			MultiStore::Standard(store) => store.get_versioned(ctx, keys, version),
		}
	}

	#[cfg(feature = "testing")]
	pub fn set_testing_hooks(&self, hooks: Arc<dyn testing::MultiStoreHooks>) {
		match self {
			MultiStore::Standard(store) => store.set_testing_hooks(hooks),
		}
	}

	#[cfg(feature = "testing")]
	pub fn clear_testing_hooks(&self) {
		match self {
			MultiStore::Standard(store) => store.clear_testing_hooks(),
		}
	}
}

impl MultiVersionStore for MultiStore {}

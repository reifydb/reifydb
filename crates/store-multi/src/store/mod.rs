// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	ops::Deref,
	sync::{
		Arc, OnceLock,
		atomic::{AtomicU64, Ordering},
	},
};

use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::storage::StorageId,
		store::{EntryKind, WalCheckpoint, storage_key_of},
	},
	key::any::TaggedKey,
	lifecycle::floor::FlushFloor,
	metrics::collect::MetricsCollector,
};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_core::{default, metrics::sample::MetricsSample};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_filter::{actor::FilterActor, config::FilterConfig, size::StaticFilterSize, size_keys::SizeKeys};
use reifydb_filter::{actor::FilterMessage, adaptive::FilterMetrics};
use reifydb_runtime::{
	actor::{mailbox::ActorRef, system::ActorSystem},
	context::clock::Clock,
	shutdown::Shutdown,
	sync::rwlock::RwLock,
};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_store::metrics::PageCacheMetrics;
use reifydb_store_commit::store::{CommitStore, MultiCommitMetrics};
use reifydb_value::{byte_size::ByteSize, count::Count};
use tracing::instrument;

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use crate::filter::source::MultiCurrentKeySource;
#[cfg(feature = "testing")]
use crate::testing::MultiStoreHooks;
use crate::{
	CommitStoreConfig,
	config::MultiStoreConfig,
	flush::ObjectPersistence,
	tier::{
		persistent::MultiPersistentTier,
		point::{MultiPointShardMetrics, MultiPointTier},
		range::{MultiRangeShardMetrics, MultiRangeTier},
	},
};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use crate::{
	config::PersistentConfig,
	flush::engine::FlushEngine,
	tier::{point::MultiPointConfig, range::MultiRangeConfig},
};

pub mod multi;
pub mod router;

use reifydb_value::error::ValueError;

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
const FILTER_KEYS: u64 = if default::TESTING {
	default::store::MULTI_FILTER_KEYS_TESTING
} else {
	default::store::MULTI_FILTER_KEYS
};

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
struct SqlitePageCacheCollector {
	persistent: MultiPersistentTier,
}

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
impl MetricsCollector for SqlitePageCacheCollector {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		let metrics = self.persistent.page_cache_metrics();
		out.push(MetricsSample::bytes("sqlite::multi", "page_cache_used_bytes", metrics.used));
		out.push(MetricsSample::counter("sqlite::multi", "page_cache_hit_count", metrics.hits.as_u64()));
		out.push(MetricsSample::counter("sqlite::multi", "page_cache_miss_count", metrics.misses.as_u64()));
		out.push(MetricsSample::count(
			"sqlite::multi",
			"page_cache_sampled_connections",
			metrics.connections_sampled.as_u64(),
		));
	}
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MultiPersistentProbeMetrics {
	pub persistent_probes: Count,
	pub persistent_absent: Count,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MultiObjectSize {
	pub object: Option<StorageId>,
	pub estimated_rows: Option<Count>,
	pub estimated_disk_bytes: Option<ByteSize>,
	pub memory_bytes: ByteSize,
}

#[derive(Clone)]
pub struct StandardMultiStore(Arc<StandardMultiStoreInner>);

pub struct StandardMultiStoreInner {
	pub(crate) commit: CommitStore,
	pub(crate) persistent: Option<MultiPersistentTier>,
	pub(crate) point: Option<MultiPointTier>,
	pub(crate) range: Option<MultiRangeTier>,

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub(crate) flush_engine: Option<Arc<FlushEngine>>,
	#[allow(dead_code)]
	pub(crate) row_settings_provider: Arc<OnceLock<Arc<dyn ObjectPersistence>>>,
	pub(crate) wal_checkpoint: Arc<OnceLock<Arc<dyn WalCheckpoint>>>,
	#[allow(dead_code)]
	pub(crate) flush_floor: Arc<RwLock<Option<Arc<dyn FlushFloor>>>>,

	pub(crate) persistent_probes: AtomicU64,
	pub(crate) persistent_absent: AtomicU64,

	pub(crate) filter: Option<ActorRef<FilterMessage>>,

	#[cfg(feature = "testing")]
	pub(crate) testing_hooks: RwLock<Option<Arc<dyn MultiStoreHooks>>>,
}

impl StandardMultiStore {
	#[instrument(name = "store::multi::new", level = "debug", skip(config), fields(
		has_persistent = config.persistent.is_some(),
	))]
	pub fn new(config: MultiStoreConfig) -> Result<Self, ValueError> {
		let commit = config.commit.storage;

		let row_settings_provider: Arc<OnceLock<Arc<dyn ObjectPersistence>>> = Arc::new(OnceLock::new());

		let wal_checkpoint: Arc<OnceLock<Arc<dyn WalCheckpoint>>> = Arc::new(OnceLock::new());

		let flush_floor: Arc<RwLock<Option<Arc<dyn FlushFloor>>>> = Arc::new(RwLock::new(None));

		let point = config.persistent.is_some().then(|| config.point.and_then(MultiPointTier::new)).flatten();

		let range = config.persistent.is_some().then(|| config.range.and_then(MultiRangeTier::new)).flatten();

		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		let (persistent, flush_engine, filter) = {
			let persistent_config = config.persistent.clone();
			let persistent = persistent_config.as_ref().map(|c| c.storage.clone());
			let filter = persistent.as_ref().map(|tier| {
				let storage = tier.sqlite_storage().clone();
				let actor = FilterActor::spawn(&config.spawner);
				actor.send(FilterMessage::Register {
					filter: storage.filter().handle(),
					source: Box::new(MultiCurrentKeySource::new(storage)),
					size: Arc::new(StaticFilterSize::new(SizeKeys::new(FILTER_KEYS))),
					config: FilterConfig::default(),
				})
				.expect("multi current filter source could not be registered");
				actor
			});
			let flush_engine = match (persistent.as_ref(), persistent_config.as_ref()) {
				(Some(persistent_storage), Some(_)) => Some(Arc::new(
					FlushEngine::new(
						commit.clone(),
						persistent_storage.clone(),
						row_settings_provider.clone(),
						wal_checkpoint.clone(),
						flush_floor.clone(),
						config.clock.clone(),
					)
					.with_point(point.clone())
					.with_range(range.clone()),
				)),
				_ => None,
			};
			(persistent, flush_engine, filter)
		};

		#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
		let (persistent, filter): (Option<MultiPersistentTier>, Option<ActorRef<FilterMessage>>) = {
			let _ = config.persistent;
			(None, None)
		};

		let point = persistent.as_ref().and(point);
		let range = persistent.as_ref().and(range);

		Ok(Self(Arc::new(StandardMultiStoreInner {
			commit,
			persistent,
			point,
			range,
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			flush_engine,
			row_settings_provider,
			wal_checkpoint,
			flush_floor,
			persistent_probes: AtomicU64::new(0),
			persistent_absent: AtomicU64::new(0),
			filter,
			#[cfg(feature = "testing")]
			testing_hooks: RwLock::new(None),
		})))
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub fn flush_engine(&self) -> Option<Arc<FlushEngine>> {
		self.flush_engine.clone()
	}

	pub fn set_row_settings_provider(&self, provider: Arc<dyn ObjectPersistence>) {
		let _ = self.row_settings_provider.set(provider);
	}

	pub fn set_wal_checkpoint(&self, checkpoint: Arc<dyn WalCheckpoint>) {
		if self.wal_checkpoint.set(checkpoint).is_err() {
			panic!(
				"the commit log checkpoint was attached twice; a second log floor holder would fight the first"
			);
		}
	}

	pub fn wal_checkpoint(&self) -> Option<Arc<dyn WalCheckpoint>> {
		self.wal_checkpoint.get().cloned()
	}

	pub fn is_persistent(&self, key: &TaggedKey) -> bool {
		match storage_key_of(key).0 {
			EntryKind::Source(storage, _) | EntryKind::PartitionedSource(storage, _) => self
				.row_settings_provider
				.get()
				.map(|provider| provider.is_persistent(storage))
				.unwrap_or(true),
			EntryKind::Multi => true,
		}
	}

	pub fn set_flush_floor(&self, flush_floor: Arc<dyn FlushFloor>) {
		*self.flush_floor.write() = Some(flush_floor);
	}

	pub fn clear_flush_floor(&self) {
		*self.flush_floor.write() = None;
	}

	#[cfg(feature = "testing")]
	pub fn set_testing_hooks(&self, hooks: Arc<dyn MultiStoreHooks>) {
		*self.testing_hooks.write() = Some(hooks);
	}

	#[cfg(feature = "testing")]
	pub fn clear_testing_hooks(&self) {
		*self.testing_hooks.write() = None;
	}

	pub fn commit(&self) -> &CommitStore {
		&self.commit
	}

	pub fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		let mut collectors: Vec<Arc<dyn MetricsCollector>> = Vec::new();
		collectors.push(Arc::new(self.commit.clone()));
		if let Some(point) = &self.point {
			collectors.push(Arc::new(point.clone()));
		}
		if let Some(range) = &self.range {
			collectors.push(Arc::new(range.clone()));
		}
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if let Some(persistent) = &self.persistent {
			collectors.push(Arc::new(SqlitePageCacheCollector {
				persistent: persistent.clone(),
			}));
		}
		collectors
	}

	pub fn persistent(&self) -> Option<&MultiPersistentTier> {
		self.persistent.as_ref()
	}

	pub fn point_shard_metrics(&self) -> Vec<MultiPointShardMetrics> {
		self.point.as_ref().map(|point| point.shard_metrics()).unwrap_or_default()
	}

	pub fn range_shard_metrics(&self) -> Vec<MultiRangeShardMetrics> {
		self.range.as_ref().map(|range| range.full_shard_metrics()).unwrap_or_default()
	}

	pub fn commit_metrics(&self) -> MultiCommitMetrics {
		self.commit.metrics()
	}

	pub fn object_sizes(&self) -> Vec<MultiObjectSize> {
		let on_disk = self.persistent.is_some();
		let mut sizes: HashMap<Option<StorageId>, MultiObjectSize> = HashMap::new();
		let mut size_of = |table: EntryKind, rows: Count, disk: ByteSize, memory: ByteSize| {
			let object = match table {
				EntryKind::Multi => None,
				EntryKind::Source(storage, _) | EntryKind::PartitionedSource(storage, _) => {
					Some(storage)
				}
			};
			let size = sizes.entry(object).or_insert_with(|| MultiObjectSize {
				object,
				estimated_rows: on_disk.then(Count::default),
				estimated_disk_bytes: on_disk.then(ByteSize::default),
				memory_bytes: ByteSize::default(),
			});
			size.estimated_rows = size.estimated_rows.map(|total| total.saturating_add(rows));
			size.estimated_disk_bytes = size.estimated_disk_bytes.map(|total| total.saturating_add(disk));
			size.memory_bytes = size.memory_bytes.saturating_add(memory);
		};
		for (table, tallies) in self.commit.table_tallies() {
			let memory = tallies.current_bytes.saturating_add(tallies.historical_bytes);
			size_of(table, Count::default(), ByteSize::default(), memory);
		}
		if let Some(persistent) = self.persistent.as_ref() {
			for size in persistent.estimated_table_sizes() {
				size_of(size.table, size.rows, size.bytes, ByteSize::default());
			}
		}
		sizes.into_values().collect()
	}

	pub fn persistent_page_cache_metrics(&self) -> Option<PageCacheMetrics> {
		self.persistent.as_ref().map(MultiPersistentTier::page_cache_metrics)
	}

	pub fn persistent_filter_metrics(&self) -> Option<FilterMetrics> {
		self.persistent.as_ref().map(|tier| tier.filter().metrics())
	}

	pub fn persistent_probe_metrics(&self) -> Option<MultiPersistentProbeMetrics> {
		self.persistent.as_ref().map(|_| MultiPersistentProbeMetrics {
			persistent_probes: Count::new(self.persistent_probes.load(Ordering::Relaxed)),
			persistent_absent: Count::new(self.persistent_absent.load(Ordering::Relaxed)),
		})
	}

	pub fn flush_pending_blocking(&self) {
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if let Some(engine) = self.flush_engine.as_ref() {
			engine.flush_pending();
		}
	}

	pub fn flush_all_blocking(&self) {
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if let Some(engine) = self.flush_engine.as_ref() {
			engine.flush_all();
		}
	}

	#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(unused_variables))]
	pub fn flush_below_blocking(&self, cutoff: CommitVersion) {
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if let Some(engine) = self.flush_engine.as_ref() {
			engine.flush_below(cutoff);
		}
	}
}

impl Deref for StandardMultiStore {
	type Target = StandardMultiStoreInner;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl Shutdown for StandardMultiStore {
	fn shutdown(&self) -> Result<(), ValueError> {
		if let Some(filter) = self.filter.as_ref() {
			let _ = filter.send(FilterMessage::Shutdown);
		}
		match self.persistent.as_ref() {
			Some(persistent) => persistent.shutdown(),
			None => Ok(()),
		}
	}
}

impl StandardMultiStore {
	pub fn testing_memory() -> Self {
		let clock = Clock::testing();
		let actor_system = ActorSystem::testing(clock.clone());
		let spawner = actor_system.spawner();
		Self::new(MultiStoreConfig {
			commit: CommitStoreConfig {
				storage: CommitStore::new(),
			},
			persistent: None,
			point: None,
			range: None,
			spawner,
			clock,
		})
		.unwrap()
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub fn testing_memory_with_persistent_sqlite() -> (Self, SqliteTempPathGuard) {
		Self::testing_memory_with_persistent_sqlite_tiers(
			MultiPointConfig::testing(),
			MultiRangeConfig::testing(),
		)
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub fn testing_memory_with_persistent_sqlite_tiers(
		point: MultiPointConfig,
		range: MultiRangeConfig,
	) -> (Self, SqliteTempPathGuard) {
		let clock = Clock::testing();
		let actor_system = ActorSystem::testing(clock.clone());
		let spawner = actor_system.spawner();
		let (persistent, guard) = PersistentConfig::sqlite_in_memory();
		let store = Self::new(MultiStoreConfig {
			commit: CommitStoreConfig {
				storage: CommitStore::new(),
			},
			persistent: Some(persistent),
			point: Some(point),
			range: Some(range),
			spawner,
			clock,
		})
		.unwrap();
		(store, guard)
	}
}

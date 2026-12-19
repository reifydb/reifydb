// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod checkpoint;
pub mod occupancy;
mod pager;
pub mod pin;
pub mod state;
pub mod walk;

use std::{ops::Deref, sync::Arc};

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_core::default;
use reifydb_core::metrics::{collect::MetricsCollector, sample::MetricsSample};
use reifydb_filter::adaptive::FilterMetrics;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_filter::{
	actor::{FilterActor, FilterMessage},
	adaptive::AdaptiveKeyFilter,
	config::FilterConfig,
};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_runtime::actor::system::ActorSpawner;
use reifydb_runtime::{
	actor::{mailbox::ActorRef, system::ActorSystem},
	context::clock::Clock,
	shutdown::Shutdown,
};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_store::metrics::PageCacheMetrics;
use reifydb_value::error::ValueError;
use reifydb_wal::lsn::Lsn;

use crate::{
	actor::{
		Waker,
		resident_flush::{FlushMessage, PendingFlush, begin_flush_pending, flush_now},
	},
	config::OperatorStoreConfig,
	error::StoreOperatorError,
	operator_queue::metrics::OperatorQueueCollector,
	persistent::{Persistent, PersistentTier},
	range::{
		OperatorRangeTier, RangeSink,
		tiers::{RangeKeyspaceMetrics, RangeTiers},
	},
	resident::{OperatorCommitGuard, Resident},
	store::{occupancy::KeyspaceOccupancy, pin::CheckpointPins},
};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use crate::{
	actor::{range_evict::RangeEvictActor, resident_evict::ResidentEvictActor, resident_flush::ResidentFlushActor},
	config::OperatorPersistentConfig,
	persistent::{Enumerate, filter::OperatorStateKeySource, size::EstimatedState},
	range::OperatorRangeConfig,
	resident::FilterCheck,
};

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
fn filter_check(spawner: &ActorSpawner, filter: Arc<AdaptiveKeyFilter>, persistent: PersistentTier) -> FilterCheck {
	let actor = FilterActor::spawn(spawner);
	Box::new(move || {
		let _ = actor.send(FilterMessage::Register {
			filter,
			source: Box::new(OperatorStateKeySource::new(persistent.clone())),
			size: Arc::new(EstimatedState::new(persistent)),
			config: FilterConfig::default(),
		});
	})
}

#[repr(u8)]
#[derive(Clone)]
pub enum OperatorStore {
	Standard(StandardOperatorStore) = 0,
}

#[derive(Clone)]
pub struct StandardOperatorStore(Arc<StandardOperatorStoreInner>);

pub struct StandardOperatorStoreInner {
	pub(crate) resident: Resident,
	pub(crate) occupancy: KeyspaceOccupancy,
	pub(crate) persistent: PersistentTier,
	pub(crate) range: OperatorRangeTier,
	pub(crate) pins: CheckpointPins,
	pub(crate) flush: Option<ActorRef<FlushMessage>>,
	#[cfg(test)]
	pub(crate) checkpoint_interlock: tests::CheckpointSlot,
	#[cfg(test)]
	pub(crate) write_interlock: tests::CheckpointSlot,
}

impl Deref for StandardOperatorStore {
	type Target = StandardOperatorStoreInner;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl StandardOperatorStore {
	pub fn new(config: OperatorStoreConfig) -> Self {
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		let flush_interval = config.resident.flush_interval;
		let resident = config.resident.storage;
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		let spawner = config.spawner;
		let range = config
			.persistent
			.is_some()
			.then(|| config.range.map(Into::into).and_then(RangeTiers::new))
			.flatten();

		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		let filter_check = config.persistent.as_ref().filter(|persistent| !persistent.storage.is_absent()).and_then(
			|persistent| {
				let operators = persistent
					.storage
					.operators()
					.expect("operator enumeration must load; a failed one skips the key filter");
				let start = filter_check(&spawner, resident.filter(), persistent.storage.clone());
				if operators.is_empty() {
					resident.attach_filter_check(start);
					return None;
				}
				Some(start)
			},
		);

		if let Some(persistent) = config.persistent.as_ref() {
			resident.operator_queues().load(&persistent.storage);
		}

		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		let (persistent, flush) = {
			if let Some(persistent) = config.persistent.as_ref() {
				resident.attach_sinks(
					persistent.storage.clone(),
					OperatorRangeTier::standard(range.clone()),
					persistent.checkpoint.clone(),
				);
			}
			let flush = config
				.persistent
				.as_ref()
				.map(|_| ResidentFlushActor::spawn(&spawner, resident.clone(), flush_interval));
			if config.persistent.is_some() {
				resident.attach_evictor(Waker::Spawned(ResidentEvictActor::spawn(
					&spawner,
					resident.clone(),
				)));
			}
			if let Some(range) = range.as_ref() {
				RangeEvictActor::spawn(
					&spawner,
					range.clone(),
					default::store::OPERATOR_RANGE_RELIEF_INTERVAL,
				);
			}
			(
				config.persistent
					.map(|persistent| persistent.storage)
					.unwrap_or(PersistentTier::Absent),
				flush,
			)
		};

		#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
		let (persistent, flush): (PersistentTier, Option<ActorRef<FlushMessage>>) = (
			config.persistent.map(|persistent| persistent.storage).unwrap_or(PersistentTier::Absent),
			None,
		);

		let range = OperatorRangeTier::standard(if persistent.is_absent() {
			None
		} else {
			range
		});
		if let Some(flush) = flush.as_ref() {
			resident.attach_flusher(Waker::Spawned(flush.clone()));
		}
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if let Some(start) = filter_check {
			start();
		}
		Self(Arc::new(StandardOperatorStoreInner {
			resident,
			occupancy: KeyspaceOccupancy::new(),
			persistent,
			range,
			pins: CheckpointPins::new(),
			flush,
			#[cfg(test)]
			checkpoint_interlock: tests::CheckpointSlot::new(),
			#[cfg(test)]
			write_interlock: tests::CheckpointSlot::new(),
		}))
	}

	pub fn resident(&self) -> &Resident {
		&self.resident
	}

	pub fn begin_commit(&self) -> OperatorCommitGuard {
		self.resident.begin_commit()
	}

	pub fn saved_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		self.persistent.saved_lsn()
	}

	pub fn occupancy(&self) -> &KeyspaceOccupancy {
		&self.occupancy
	}

	pub fn persistent(&self) -> &PersistentTier {
		&self.persistent
	}

	pub fn begin_flush_pending(&self) -> PendingFlush {
		match &self.flush {
			Some(actor) => begin_flush_pending(actor),
			None => PendingFlush::Decided(true),
		}
	}

	pub fn range(&self) -> &OperatorRangeTier {
		&self.range
	}

	pub fn range_keyspace_metrics(&self) -> Vec<RangeKeyspaceMetrics> {
		self.range.keyspace_metrics()
	}

	pub fn filter_metrics(&self) -> FilterMetrics {
		self.resident.filter_metrics()
	}

	pub fn persistent_page_cache_metrics(&self) -> Option<PageCacheMetrics> {
		self.persistent.page_cache_metrics()
	}

	pub fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		let mut collectors = Persistent::metrics_collectors(&self.persistent);
		if let Some(tiers) = self.range.tiers() {
			collectors.push(Arc::new(tiers.clone()));
		}
		collectors.push(Arc::new(CheckpointCollector(self.clone())));
		collectors.push(Arc::new(OperatorQueueCollector(self.clone())));
		collectors
	}
}

struct CheckpointCollector(StandardOperatorStore);

impl MetricsCollector for CheckpointCollector {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		let flows = self
			.0
			.checkpoint_list()
			.unwrap_or_else(|err| panic!("flow checkpoints could not be listed for metrics: {err}"));
		let oldest = flows
			.iter()
			.filter_map(|flow| {
				let checkpoint = self.0.checkpoint_get(*flow).unwrap_or_else(|err| {
					panic!("flow {} checkpoint could not be read for metrics: {err}", flow.0)
				});
				checkpoint.map(|checkpoint| (*flow, checkpoint))
			})
			.min_by_key(|(_, checkpoint)| checkpoint.lsn);
		out.push(MetricsSample::count("operator_checkpoints", "flows", flows.len() as u64));
		if let Some((flow, checkpoint)) = oldest {
			out.push(MetricsSample::count("operator_checkpoints", "oldest_flow", flow.0));
			out.push(MetricsSample::count("operator_checkpoints", "oldest_lsn", checkpoint.lsn.as_u64()));
			out.push(MetricsSample::version(
				"operator_checkpoints",
				"oldest_version",
				checkpoint.version.0,
			));
		}
	}
}

impl Shutdown for StandardOperatorStore {
	fn shutdown(&self) -> Result<(), ValueError> {
		if self.persistent.is_absent() {
			return Ok(());
		}
		flush_now(&self.resident);
		self.persistent.shutdown()
	}
}

impl OperatorStore {
	pub fn standard(config: OperatorStoreConfig) -> Self {
		OperatorStore::Standard(StandardOperatorStore::new(config))
	}

	pub fn testing_memory() -> Self {
		let clock = Clock::testing();
		let actor_system = ActorSystem::testing(clock);
		let spawner = actor_system.spawner();
		Self::standard(OperatorStoreConfig::memory(spawner))
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub fn testing_memory_with_persistent_sqlite() -> (Self, SqliteTempPathGuard) {
		let clock = Clock::testing();
		let actor_system = ActorSystem::testing(clock);
		let spawner = actor_system.spawner();
		let (persistent, guard) = OperatorPersistentConfig::sqlite_in_memory();
		(
			Self::standard(OperatorStoreConfig {
				range: Some(OperatorRangeConfig::testing()),
				..OperatorStoreConfig::sqlite(persistent, spawner)
			}),
			guard,
		)
	}

	pub fn resident(&self) -> &Resident {
		match self {
			OperatorStore::Standard(store) => store.resident(),
		}
	}

	pub fn begin_commit(&self) -> OperatorCommitGuard {
		match self {
			OperatorStore::Standard(store) => store.begin_commit(),
		}
	}

	pub fn saved_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		match self {
			OperatorStore::Standard(store) => store.saved_lsn(),
		}
	}

	pub fn occupancy(&self) -> &KeyspaceOccupancy {
		match self {
			OperatorStore::Standard(store) => store.occupancy(),
		}
	}

	pub fn persistent(&self) -> &PersistentTier {
		match self {
			OperatorStore::Standard(store) => store.persistent(),
		}
	}

	pub fn begin_flush_pending(&self) -> PendingFlush {
		match self {
			OperatorStore::Standard(store) => store.begin_flush_pending(),
		}
	}

	pub fn range(&self) -> &OperatorRangeTier {
		match self {
			OperatorStore::Standard(store) => store.range(),
		}
	}

	pub fn range_keyspace_metrics(&self) -> Vec<RangeKeyspaceMetrics> {
		match self {
			OperatorStore::Standard(store) => store.range_keyspace_metrics(),
		}
	}

	pub fn persistent_page_cache_metrics(&self) -> Option<PageCacheMetrics> {
		match self {
			OperatorStore::Standard(store) => store.persistent_page_cache_metrics(),
		}
	}

	pub fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		match self {
			OperatorStore::Standard(store) => store.metrics_collectors(),
		}
	}
}

impl Shutdown for OperatorStore {
	fn shutdown(&self) -> Result<(), ValueError> {
		match self {
			OperatorStore::Standard(store) => store.shutdown(),
		}
	}
}

#[cfg(test)]
pub(crate) mod tests;

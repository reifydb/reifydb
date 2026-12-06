// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	common::CommitVersion,
	event::metric::{MultiEviction, MultiSweptEvent},
	interface::{
		catalog::config::{ConfigKey, GetConfig},
		store::EntryKind,
	},
	lifecycle::{
		class::{Floor, FloorTerm, LifecycleClass},
		metrics::GcMetrics,
		progress::Progress,
		task::LifecycleTask,
	},
};
use reifydb_runtime::context::clock::Clock;
use reifydb_store_commit::store::CommitStore;
use reifydb_store_multi::store::StandardMultiStore;
use reifydb_value::value::duration::Duration;
use tracing::{debug, instrument, trace};

use crate::plane::LifecyclePlane;

pub struct Actor {
	store: StandardMultiStore,
	plane: LifecyclePlane,
	clock: Clock,
	config: Arc<dyn GetConfig>,
}

impl Actor {
	pub fn new(store: StandardMultiStore, plane: LifecyclePlane, clock: Clock, config: Arc<dyn GetConfig>) -> Self {
		Self {
			store,
			plane,
			clock,
			config,
		}
	}

	#[inline]
	fn batch_size(&self) -> usize {
		self.config.get_config_uint64(ConfigKey::HistoricalGcBatchSize) as usize
	}

	#[inline]
	fn finish_sweep(&self, cutoff: CommitVersion, binding: FloorTerm, backlog: u64, stats: &GcMetrics) {
		self.plane.record_reclamation(
			LifecycleClass::BufferHistoricalGc,
			Some((Floor::Version(cutoff), binding)),
			stats.versions_dropped,
			backlog,
		);

		if stats.versions_dropped > 0 {
			debug!(
				cutoff = cutoff.0,
				objects_scanned = stats.objects_scanned,
				versions_dropped = stats.versions_dropped,
				"Historical GC sweep completed"
			);
		} else {
			trace!(cutoff = cutoff.0, "Historical GC sweep completed (no drops)");
		}
	}

	#[instrument(name = "lifecycle::gc::historical::sweep_shape", level = "trace", skip_all, fields(?entry_kind, cutoff = cutoff.0, dropped))]
	fn sweep_shape(
		&self,
		buffer: &CommitStore,
		entry_kind: EntryKind,
		cutoff: CommitVersion,
		batch_size: usize,
	) -> (u64, u64) {
		let (removed, remaining) = buffer.gc(entry_kind, cutoff, batch_size);
		if removed.is_empty() {
			return (0, remaining);
		}

		let count = removed.len() as u64;
		let evictions = removed
			.into_iter()
			.map(|entry| MultiEviction {
				key: entry.key,
				value_bytes: entry.value_bytes,
				current: entry.current,
			})
			.collect();
		self.store.event_bus().emit(MultiSweptEvent::new(evictions, vec![], cutoff));
		(count, remaining)
	}

	#[instrument(name = "lifecycle::gc::historical::sweep", level = "debug", skip_all)]
	fn run_sweep(&self) -> u64 {
		let buffer = self.store.commit();
		let now = self.clock.now();
		let floor = self.plane.cutoff_with_binding(LifecycleClass::BufferHistoricalGc, now, None);
		let Some((cutoff, binding)) = floor
			.and_then(|(floor, term)| floor.version().map(|version| (version, term)))
			.filter(|(version, _)| version.0 != 0)
		else {
			self.plane.record_reclamation(LifecycleClass::BufferHistoricalGc, floor, 0, 0);
			return 0;
		};
		let entry_kinds = buffer.list_all_entry_kinds();
		if entry_kinds.is_empty() {
			return 0;
		}

		let batch_size = self.batch_size();
		let mut stats = GcMetrics::default();
		let mut backlog = 0;
		for entry_kind in entry_kinds {
			let (dropped, remaining) = self.sweep_shape(buffer, entry_kind, cutoff, batch_size);
			stats.objects_scanned += 1;
			stats.versions_dropped += dropped;
			backlog += remaining;
		}
		self.finish_sweep(cutoff, binding, backlog, &stats);
		backlog
	}
}

pub struct HistoricalGcTask {
	actor: Actor,
}

impl HistoricalGcTask {
	pub fn new(store: StandardMultiStore, plane: LifecyclePlane, clock: Clock, config: Arc<dyn GetConfig>) -> Self {
		Self {
			actor: Actor::new(store, plane, clock, config),
		}
	}
}

impl LifecycleTask for HistoricalGcTask {
	fn name(&self) -> &'static str {
		"historical-gc"
	}

	fn interval(&self) -> Duration {
		self.actor.config.get_config_duration(ConfigKey::HistoricalGcInterval)
	}

	fn classes(&self) -> &'static [LifecycleClass] {
		&[LifecycleClass::BufferHistoricalGc]
	}

	#[instrument(name = "lifecycle::gc::historical::slice", level = "debug", skip_all)]
	fn run_slice(&mut self) -> Progress {
		if self.actor.run_sweep() > 0 {
			Progress::Yielded
		} else {
			Progress::Exhausted
		}
	}
}

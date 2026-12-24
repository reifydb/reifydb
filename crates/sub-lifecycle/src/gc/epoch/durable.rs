// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::Catalog;
use reifydb_core::{event::lifecycle::VersionEpochSampledEvent, lifecycle::gate::LifecycleStartupGate};
use reifydb_engine::engine::StandardEngine;
use reifydb_model::{
	epoch::EpochSeconds,
	interface::catalog::config::{ConfigKey, GetConfig},
	lifecycle::{
		class::LifecycleClass,
		progress::Progress,
		task::{LifecycleLane, LifecycleTask},
	},
};
use reifydb_runtime::version_epoch::VersionEpoch;
use reifydb_value::{
	count::Count,
	error::ValueError,
	value::{duration::Duration, identity::IdentityId},
};
use tracing::{debug, instrument};

use crate::{engine::LifecycleEngine, gc::epoch::log::EpochLog, plane::horizon::history_horizon};

const PRUNE_BUDGET: usize = 1024;

#[instrument(name = "lifecycle::gc::epoch::hydrate", level = "debug", skip_all)]
pub fn hydrate(engine: &StandardEngine, horizon: Duration) -> Result<usize, ValueError> {
	hydrate_into(engine, horizon, engine.version_epoch())
}

pub fn hydrate_into(engine: &StandardEngine, horizon: Duration, epoch: &VersionEpoch) -> Result<usize, ValueError> {
	let now = EpochSeconds::from_datetime(engine.clock().now());
	let oldest_covered =
		now.to_datetime().checked_sub(horizon).map(EpochSeconds::from_datetime).unwrap_or_default();

	let samples = EpochLog::new(engine.clone()).read_since(oldest_covered, now)?;
	for sample in &samples {
		epoch.backfill(sample.at, sample.version);
	}

	if !samples.is_empty() {
		debug!(
			samples = samples.len(),
			oldest = samples.first().map(|sample| sample.at.seconds()),
			"version epoch hydrated from durable samples"
		);
	}

	Ok(samples.len())
}

pub struct EpochLogTask<E: LifecycleEngine = StandardEngine> {
	engine: E,
	catalog: Catalog,
	gate: LifecycleStartupGate,
	log: EpochLog<E>,
	pruned_since_emit: Count,
}

impl<E: LifecycleEngine> EpochLogTask<E> {
	pub fn new(engine: E, gate: LifecycleStartupGate) -> Self {
		let catalog = engine.catalog();
		Self {
			log: EpochLog::new(engine.clone()),
			engine,
			catalog,
			gate,
			pruned_since_emit: Count::ZERO,
		}
	}

	fn epoch(&self) -> &VersionEpoch {
		self.engine.version_epoch()
	}

	#[instrument(name = "lifecycle::gc::epoch::persist", level = "debug", skip_all)]
	fn persist_sample(&mut self, now: EpochSeconds) -> Result<bool, ValueError> {
		let version = self.engine.current_version()?;
		if !self.log.write(now, version)? {
			return Ok(false);
		}
		self.epoch().backfill(now, version.0);
		Ok(true)
	}

	fn emit_sampled(&mut self) {
		let durable_samples = match self.log.durable_count() {
			Ok(count) => Count::new(count),
			Err(e) => panic!("durable epoch sample count failed: {}", e),
		};
		self.engine.event_bus().emit(VersionEpochSampledEvent::new(durable_samples, self.pruned_since_emit));
		self.pruned_since_emit = Count::ZERO;
	}

	#[instrument(name = "lifecycle::gc::epoch::prune", level = "debug", skip_all)]
	fn prune(&mut self, now: EpochSeconds) -> Result<Progress, ValueError> {
		let horizon = history_horizon(&self.catalog);
		let Some(cutoff) = now.to_datetime().checked_sub(horizon) else {
			return Ok(Progress::Exhausted);
		};

		let expired = self.log.expired_before(EpochSeconds::from_datetime(cutoff), PRUNE_BUDGET)?;

		if expired.is_empty() {
			return Ok(Progress::Exhausted);
		}

		let drained = expired.len();
		let mut txn = self.engine.begin_command(IdentityId::system())?;
		for key in expired {
			txn.remove(vec![(key.clone().into(), None)])?;
		}
		txn.commit_unchecked()?;

		self.pruned_since_emit = self.pruned_since_emit.saturating_add(Count::new(drained as u64));
		debug!(pruned = drained, cutoff = cutoff.to_nanos(), "pruned epoch samples beyond the history horizon");

		if drained >= PRUNE_BUDGET {
			Ok(Progress::Yielded)
		} else {
			Ok(Progress::Exhausted)
		}
	}
}

impl<E: LifecycleEngine> LifecycleTask for EpochLogTask<E> {
	fn name(&self) -> &'static str {
		"epoch-log"
	}

	fn lane(&self) -> LifecycleLane {
		LifecycleLane::Maintenance
	}

	fn interval(&self) -> Duration {
		self.catalog.get_config_duration(ConfigKey::EpochBucketInterval)
	}

	fn classes(&self) -> &'static [LifecycleClass] {
		&[LifecycleClass::EpochLog]
	}

	#[instrument(name = "lifecycle::gc::epoch::slice", level = "debug", skip_all)]
	fn run_slice(&mut self) -> Progress {
		let now = EpochSeconds::from_datetime(self.engine.clock().now());

		let stats = self.engine.version_epoch().stats();
		debug!(
			samples = stats.samples,
			coverage_seconds = stats.coverage.seconds(),
			unresolved_lookups = stats.unresolved_lookups,
			"version epoch coverage"
		);

		let persisted = match self.persist_sample(now) {
			Ok(persisted) => persisted,
			Err(e) => panic!("durable version-epoch sample failed: {}", e),
		};

		let progress = if self.gate.is_open() {
			match self.prune(now) {
				Ok(progress) => progress,
				Err(e) => panic!("epoch sample pruning failed: {}", e),
			}
		} else {
			self.gate.record_skip();
			Progress::Exhausted
		};

		if persisted {
			self.emit_sampled();
		}
		progress
	}
}

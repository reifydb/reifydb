// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::{
	interface::catalog::config::{ConfigKey, GetConfig},
	lifecycle::{
		class::LifecycleClass,
		progress::Progress,
		task::{LifecycleLane, LifecycleTask},
	},
};
use reifydb_runtime::context::clock::Clock;
use reifydb_store_multi::flush::engine::FlushEngine;
use reifydb_value::{byte_size::ByteSize, value::duration::Duration};
use tracing::instrument;

use crate::plane::LifecyclePlane;

pub struct PersistentFlushTask {
	engine: Arc<FlushEngine>,
	config: Arc<dyn GetConfig>,
	plane: LifecyclePlane,
	clock: Clock,
	interval: Duration,
}

impl PersistentFlushTask {
	pub fn new(
		engine: Arc<FlushEngine>,
		config: Arc<dyn GetConfig>,
		plane: LifecyclePlane,
		clock: Clock,
		interval: Duration,
	) -> Self {
		Self {
			engine,
			config,
			plane,
			clock,
			interval,
		}
	}
}

impl LifecycleTask for PersistentFlushTask {
	fn name(&self) -> &'static str {
		"persistent-flush"
	}

	fn lane(&self) -> LifecycleLane {
		LifecycleLane::Storage
	}

	fn interval(&self) -> Duration {
		self.interval
	}

	fn classes(&self) -> &'static [LifecycleClass] {
		&[LifecycleClass::PersistentFlush]
	}

	#[instrument(name = "lifecycle::store::flush::slice", level = "debug", skip_all)]
	fn run_slice(&mut self) -> Progress {
		let budget =
			ByteSize::from_bytes(self.config.get_config_uint64(ConfigKey::MultiFlushSliceBytes).max(1));
		let now = self.clock.now();

		let Some(floor) = self.plane.cutoff_with_binding(LifecycleClass::PersistentFlush, now, None) else {
			self.plane.record_reclamation(LifecycleClass::PersistentFlush, None, 0, 0);
			return Progress::Exhausted;
		};

		let outcome = self.engine.sweep_slice(budget);
		self.plane.record_reclamation(
			LifecycleClass::PersistentFlush,
			Some(floor),
			outcome.reclaimed,
			outcome.backlog,
		);

		if outcome.progress.is_yielded() {
			self.plane.record_budget_exhausted(LifecycleClass::PersistentFlush);
		}
		outcome.progress
	}
}

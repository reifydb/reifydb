// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	interface::catalog::config::{ConfigKey, GetConfig},
	lifecycle::{
		class::LifecycleClass,
		progress::Progress,
		task::{LifecycleLane, LifecycleTask},
	},
};
use reifydb_value::value::duration::Duration;
use tracing::{debug, instrument};

use crate::plane::LifecyclePlane;

pub struct CatalogTrimTask {
	engine: StandardEngine,
	plane: LifecyclePlane,
	config: Arc<dyn GetConfig>,
}

impl CatalogTrimTask {
	pub fn new(engine: StandardEngine, plane: LifecyclePlane, config: Arc<dyn GetConfig>) -> Self {
		Self {
			engine,
			plane,
			config,
		}
	}
}

impl LifecycleTask for CatalogTrimTask {
	fn name(&self) -> &'static str {
		"catalog-trim"
	}

	fn lane(&self) -> LifecycleLane {
		LifecycleLane::Maintenance
	}

	fn interval(&self) -> Duration {
		self.config.get_config_duration(ConfigKey::HistoricalGcInterval)
	}

	fn classes(&self) -> &'static [LifecycleClass] {
		&[LifecycleClass::CatalogTrim]
	}

	#[instrument(name = "lifecycle::gc::catalog::slice", level = "debug", skip_all)]
	fn run_slice(&mut self) -> Progress {
		let floor =
			self.plane.cutoff_with_binding(LifecycleClass::CatalogTrim, self.engine.clock().now(), None);
		let removed = floor
			.as_ref()
			.and_then(|(floor, _)| floor.version())
			.map_or(0, |cutoff| self.engine.catalog().cache().trim(cutoff));
		self.plane.record_reclamation(LifecycleClass::CatalogTrim, floor, removed as u64, 0);
		if removed > 0 {
			debug!(removed, "old catalog definitions removed");
		}
		Progress::Exhausted
	}
}

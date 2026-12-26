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
use reifydb_store_multi::flush::engine::FlushEngine;
use reifydb_value::{byte_size::ByteSize, value::duration::Duration};

const CHECK_EVERY: Duration = Duration::from_seconds_const(1);

pub struct FlushPressureTask {
	engine: Arc<FlushEngine>,
	config: Arc<dyn GetConfig>,
	limit: ByteSize,
	kept: ByteSize,
	flushing: bool,
}

impl FlushPressureTask {
	pub fn new(engine: Arc<FlushEngine>, config: Arc<dyn GetConfig>, limit: ByteSize) -> Self {
		Self {
			engine,
			config,
			limit,
			kept: ByteSize::ZERO,
			flushing: false,
		}
	}
}

impl LifecycleTask for FlushPressureTask {
	fn name(&self) -> &'static str {
		"persistent-flush-pressure"
	}

	fn lane(&self) -> LifecycleLane {
		LifecycleLane::Storage
	}

	fn interval(&self) -> Duration {
		CHECK_EVERY
	}

	fn classes(&self) -> &'static [LifecycleClass] {
		&[]
	}

	fn run_slice(&mut self) -> Progress {
		if !self.flushing {
			let buffered = self.engine.buffered_bytes();
			self.kept = self.kept.min(buffered);
			if buffered.saturating_sub(self.kept) < self.limit {
				return Progress::Exhausted;
			}
			self.flushing = true;
		}
		let budget =
			ByteSize::from_bytes(self.config.get_config_uint64(ConfigKey::MultiFlushSliceBytes).max(1));
		let progress = self.engine.sweep_slice(budget).progress;
		if !progress.is_yielded() {
			self.flushing = false;
			self.kept = self.engine.buffered_bytes();
		}
		progress
	}
}

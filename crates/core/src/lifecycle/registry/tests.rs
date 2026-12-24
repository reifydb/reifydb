// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::lifecycle::{class::LifecycleClass, progress::Progress, task::LifecycleLane};
use reifydb_value::value::duration::Duration;

use super::*;

struct CountingTask {
	remaining: usize,
	slices: Arc<Mutex<usize>>,
}

impl LifecycleTask for CountingTask {
	fn name(&self) -> &'static str {
		"counting"
	}

	fn lane(&self) -> LifecycleLane {
		LifecycleLane::Maintenance
	}

	fn interval(&self) -> Duration {
		Duration::from_seconds(1).unwrap()
	}

	fn classes(&self) -> &'static [LifecycleClass] {
		&[]
	}

	fn run_slice(&mut self) -> Progress {
		*self.slices.lock() += 1;
		if self.remaining > 0 {
			self.remaining -= 1;
		}
		if self.remaining == 0 {
			Progress::Exhausted
		} else {
			Progress::Yielded
		}
	}
}

#[test]
fn registry_collects_and_drains_tasks() {
	let registry = LifecycleRegistry::new();
	assert!(registry.is_empty(), "a fresh registry holds no tasks");
	registry.register(Box::new(CountingTask {
		remaining: 1,
		slices: Arc::new(Mutex::new(0)),
	}));
	assert!(!registry.is_empty(), "a registered task must be visible before the subsystem drains it");
	let taken = registry.take();
	assert_eq!(taken.len(), 1, "take must hand every registered task to the subsystem exactly once");
	assert!(registry.is_empty(), "take must empty the registry so the subsystem is the sole owner");
}

#[test]
fn run_slice_reports_yielded_until_work_is_exhausted() {
	let slices = Arc::new(Mutex::new(0usize));
	let mut task = CountingTask {
		remaining: 3,
		slices: slices.clone(),
	};
	assert_eq!(task.run_slice(), Progress::Yielded, "first of three slices still has work left");
	assert_eq!(task.run_slice(), Progress::Yielded, "second slice still has work left");
	assert_eq!(task.run_slice(), Progress::Exhausted, "the final slice must report Exhausted");
	assert_eq!(*slices.lock(), 3, "each slice must run exactly once");
}

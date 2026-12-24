// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use reifydb_model::lifecycle::{
	class::LifecycleClass,
	progress::Progress,
	task::{LifecycleLane, LifecycleTask},
};
use reifydb_runtime::context::clock::Clock;
use reifydb_value::value::duration::Duration;

#[derive(Clone)]
pub struct LifecycleStartupGate {
	inner: Arc<Inner>,
}

struct Inner {
	clock: Clock,
	armed_at_nanos: i64,
	delay: Duration,
	skipped_slices: AtomicU64,
}

impl LifecycleStartupGate {
	pub fn arm(clock: Clock, delay: Duration) -> Self {
		let armed_at_nanos = clock.now().to_nanos();
		Self {
			inner: Arc::new(Inner {
				clock,
				armed_at_nanos,
				delay,
				skipped_slices: AtomicU64::new(0),
			}),
		}
	}

	pub fn open(clock: Clock) -> Self {
		Self::arm(clock, Duration::zero())
	}

	pub fn is_open(&self) -> bool {
		if self.inner.delay.is_zero() {
			return true;
		}
		let now = self.inner.clock.now();
		match now.checked_sub(self.inner.delay) {
			Some(released) => released.to_nanos() >= self.inner.armed_at_nanos,
			None => false,
		}
	}

	pub fn record_skip(&self) {
		self.inner.skipped_slices.fetch_add(1, Ordering::Relaxed);
	}

	pub fn skipped_slices(&self) -> u64 {
		self.inner.skipped_slices.load(Ordering::Relaxed)
	}
}

pub struct Gated<T: LifecycleTask> {
	inner: T,
	gate: LifecycleStartupGate,
}

impl<T: LifecycleTask> Gated<T> {
	pub fn new(inner: T, gate: LifecycleStartupGate) -> Self {
		Self {
			inner,
			gate,
		}
	}
}

impl<T: LifecycleTask> LifecycleTask for Gated<T> {
	fn name(&self) -> &'static str {
		self.inner.name()
	}

	fn lane(&self) -> LifecycleLane {
		self.inner.lane()
	}

	fn interval(&self) -> Duration {
		self.inner.interval()
	}

	fn classes(&self) -> &'static [LifecycleClass] {
		self.inner.classes()
	}

	fn run_slice(&mut self) -> Progress {
		if !self.gate.is_open() {
			self.gate.record_skip();
			return Progress::Exhausted;
		}
		self.inner.run_slice()
	}
}

#[cfg(test)]
mod tests;

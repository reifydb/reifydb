// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::lifecycle::{
	class::LifecycleClass,
	progress::Progress,
	task::{LifecycleLane, LifecycleTask},
};
use reifydb_value::value::duration::Duration;

use crate::plane::LifecyclePlane;

pub struct Measured<T: LifecycleTask> {
	inner: T,
	plane: LifecyclePlane,
}

impl<T: LifecycleTask> Measured<T> {
	pub fn new(inner: T, plane: LifecyclePlane) -> Self {
		Self {
			inner,
			plane,
		}
	}
}

impl<T: LifecycleTask> LifecycleTask for Measured<T> {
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
		for class in self.inner.classes() {
			self.plane.record_liveness(*class);
		}
		self.inner.run_slice()
	}
}

#[cfg(test)]
mod tests;

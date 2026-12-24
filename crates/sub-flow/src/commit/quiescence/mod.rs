// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use reifydb_model::{commit::position::ReaderPosition, common::CommitVersion};

use crate::progress::tracker::FlowPositionTracker;

#[derive(Clone)]
pub struct FlowMaterialization {
	inner: Arc<FlowMaterializationInner>,
}

struct FlowMaterializationInner {
	polled_through: ReaderPosition,
	flows: FlowPositionTracker,
	materialized_through: AtomicU64,
	latch: AtomicU64,
}

impl FlowMaterialization {
	pub fn new(polled_through: ReaderPosition, flows: FlowPositionTracker) -> Self {
		Self {
			inner: Arc::new(FlowMaterializationInner {
				polled_through,
				flows,
				materialized_through: AtomicU64::new(0),
				latch: AtomicU64::new(0),
			}),
		}
	}

	pub fn record_output(&self, version: CommitVersion) {
		self.inner.materialized_through.fetch_max(version.0, Ordering::AcqRel);
	}

	pub fn materialized_through(&self) -> CommitVersion {
		CommitVersion(self.inner.materialized_through.load(Ordering::Acquire))
	}

	pub fn caught_up(&self) -> CommitVersion {
		let poll = self.inner.polled_through.get();

		let Some(slowest) = self.inner.flows.all().values().min().copied() else {
			return CommitVersion(self.latch(poll.0));
		};

		if slowest.0 < self.inner.materialized_through.load(Ordering::Acquire) {
			return CommitVersion(self.inner.latch.load(Ordering::Acquire));
		}

		CommitVersion(self.latch(poll.0.min(slowest.0)))
	}

	fn latch(&self, candidate: u64) -> u64 {
		self.inner.latch.fetch_max(candidate, Ordering::AcqRel).max(candidate)
	}
}

#[cfg(test)]
mod tests;

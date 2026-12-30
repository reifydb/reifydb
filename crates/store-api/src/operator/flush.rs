// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::byte_size::ByteSize;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OperatorBufferMetrics {
	pub wakes: u64,
	pub tick_wakes: u64,
	pub slices: u64,
	pub persisted: u64,
	pub released: ByteSize,
	pub backlog: ByteSize,
}

pub trait CommitTracker: Send + Sync {
	fn end_commit(&self, id: u64);
}

pub struct OperatorCommitGuard {
	tracked: Option<(Arc<dyn CommitTracker>, u64)>,
}

impl OperatorCommitGuard {
	pub fn tracked(tracker: Arc<dyn CommitTracker>, id: u64) -> Self {
		Self {
			tracked: Some((tracker, id)),
		}
	}

	pub fn untracked() -> Self {
		Self {
			tracked: None,
		}
	}
}

impl Drop for OperatorCommitGuard {
	fn drop(&mut self) {
		if let Some((tracker, id)) = self.tracked.take() {
			tracker.end_commit(id);
		}
	}
}

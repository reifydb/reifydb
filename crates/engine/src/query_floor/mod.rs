// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{common::CommitVersion, lifecycle::floor::QueryFloor};

use crate::engine::StandardEngine;

impl QueryFloor for StandardEngine {
	fn effective_gc_cutoff(&self) -> CommitVersion {
		let qdu = self.query_done_until();
		let lease_min = self.multi().leases().active_min().unwrap_or(CommitVersion(u64::MAX));
		qdu.min(lease_min)
	}
}

#[cfg(test)]
mod tests;

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use reifydb_model::common::CommitVersion;
use reifydb_value::error::ValueError;

pub trait VersionProvider: Send + Sync + Clone {
	fn next(&self) -> Result<CommitVersion, ValueError>;
	fn reserve(&self) -> Result<CommitVersion, ValueError>;
	fn publish(&self, version: CommitVersion);
	fn current(&self) -> Result<CommitVersion, ValueError>;
}

#[derive(Clone)]
pub struct StandardVersionProvider {
	next_version: Arc<AtomicU64>,
}

impl StandardVersionProvider {
	pub fn new(last: CommitVersion) -> Self {
		Self {
			next_version: Arc::new(AtomicU64::new(last.0)),
		}
	}
}

impl VersionProvider for StandardVersionProvider {
	fn next(&self) -> Result<CommitVersion, ValueError> {
		Ok(CommitVersion(self.next_version.fetch_add(1, Ordering::SeqCst) + 1))
	}

	fn reserve(&self) -> Result<CommitVersion, ValueError> {
		Ok(CommitVersion(self.next_version.load(Ordering::SeqCst) + 1))
	}

	fn publish(&self, version: CommitVersion) {
		self.next_version.fetch_max(version.0, Ordering::SeqCst);
	}

	fn current(&self) -> Result<CommitVersion, ValueError> {
		Ok(CommitVersion(self.next_version.load(Ordering::SeqCst)))
	}
}

#[cfg(test)]
pub mod tests;

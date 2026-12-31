// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::wal::sync::WalMode;
use reifydb_model::common::{CommitVersion, progress::CommitProgress};
use reifydb_store_commit::MultiVersionScope;
use reifydb_transaction_api::multi::RangeScope;
use reifydb_value::{error::ValueError, value::duration::Duration};

use crate::multi::transaction::{
	MultiTransactionInner, read::MultiReadTransactionImpl, write::MultiWriteTransactionImpl,
};

#[inline]
pub fn into_multi_scope(scope: RangeScope, read: CommitVersion) -> MultiVersionScope {
	match scope {
		RangeScope::All => MultiVersionScope::AsOf {
			read,
		},
		RangeScope::After(after) => MultiVersionScope::Between {
			after,
			read,
		},
	}
}

pub mod combining;
pub mod conflict;
pub mod done_until;
pub mod marker;
#[allow(clippy::module_inception)]
pub mod multi;
pub(crate) mod oracle;
pub mod pending;
pub mod transaction;

impl MultiTransactionInner {
	pub fn current_version(&self) -> Result<CommitVersion, ValueError> {
		self.tm.version()
	}

	pub fn commit_progress(&self) -> Result<CommitProgress, ValueError> {
		self.tm.progress()
	}

	pub fn sync_commit_log(&self) {
		if let WalMode::Async {
			..
		}
		| WalMode::CheckpointSync = self.wal().mode()
		{
			self.wal().sync().unwrap_or_else(|err| panic!("multi commit log failed to sync: {err}"));
		}
	}

	pub fn done_until(&self) -> CommitVersion {
		self.tm.done_until()
	}

	pub fn wait_for_mark_timeout(&self, version: CommitVersion, timeout: Duration) -> bool {
		self.tm.wait_for_mark_timeout(version, timeout)
	}

	pub fn notify_on_mark(&self, version: CommitVersion, callback: Box<dyn FnOnce() + Send>) {
		self.tm.notify_on_mark(version, callback);
	}
}

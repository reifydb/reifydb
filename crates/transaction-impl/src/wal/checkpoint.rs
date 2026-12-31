// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{interface::store::WalCheckpoint, wal::sync::WalMode};
use reifydb_model::common::CommitVersion;
use reifydb_value::error::ValueError;

use crate::{multi::transaction::version::VersionProvider, wal::StoreCheckpoint};

impl WalCheckpoint for StoreCheckpoint {
	fn make_durable(&self) -> Result<CommitVersion, ValueError> {
		let shared = self.shared();
		let version = shared.versions.current()?;
		let appended = shared.wal.appended();
		let durable = shared.wal.sync().unwrap_or_else(|err| {
			panic!(
				"commit log failed to flush for the {} checkpoint at version {}: {err}",
				self.log_floor.name(),
				version.0
			)
		});
		assert!(
			shared.wal.mode() == WalMode::Off || durable >= appended,
			"the commit log is synced only through {durable:?} but the {} checkpoint at version {} needs \
			 {appended:?}, so the store would save commits a crash takes out of the log",
			self.log_floor.name(),
			version.0
		);
		Ok(version)
	}

	fn saved_through(&self, version: CommitVersion) -> Result<(), ValueError> {
		let shared = self.shared();
		let Some(lsn) = shared.inner.write().lsn_through(version) else {
			return Ok(());
		};
		self.log_floor.advance(lsn).unwrap_or_else(|err| {
			panic!(
				"commit log floor {} failed to advance to lsn {} for version {}: {err}",
				self.log_floor.name(),
				lsn.as_u64(),
				version.0
			)
		});
		shared.wal.gc().unwrap_or_else(|err| {
			panic!(
				"commit log gc failed after log floor {} reached lsn {} for version {}: {err}",
				self.log_floor.name(),
				lsn.as_u64(),
				version.0
			)
		});
		Ok(())
	}
}

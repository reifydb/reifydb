// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::{commit::CommitFloor, store::WalFloorCheckpoint};
use reifydb_value::error::ValueError;
use reifydb_wal::lsn::Lsn;

use crate::wal::{WalCommitFloor, WalFloorCheckpointer};

impl WalFloorCheckpoint for WalFloorCheckpointer {
	fn make_durable(&self, through: Lsn) -> Result<(), ValueError> {
		if self.wal.durable() >= Some(through) {
			return Ok(());
		}
		self.wal.sync().unwrap_or_else(|err| {
			panic!(
				"commit log failed to flush for the {} checkpoint at lsn {}: {err}",
				self.floor.name(),
				through.as_u64()
			)
		});
		Ok(())
	}

	fn saved_through(&self, through: Lsn) -> Result<(), ValueError> {
		self.floor.advance(through).unwrap_or_else(|err| {
			panic!(
				"commit log floor {} failed to advance to lsn {}: {err}",
				self.floor.name(),
				through.as_u64()
			)
		});
		self.wal.gc().unwrap_or_else(|err| {
			panic!(
				"commit log gc failed after log floor {} reached lsn {}: {err}",
				self.floor.name(),
				through.as_u64()
			)
		});
		Ok(())
	}

	fn durable_head(&self) -> Result<Option<Lsn>, ValueError> {
		let cursors = self.wal.cursors().unwrap_or_else(|err| {
			panic!(
				"commit log durable head could not be read for the {} checkpoint: {err}",
				self.floor.name()
			)
		});
		Ok(cursors.durable)
	}

	fn appended_head(&self) -> Result<Option<Lsn>, ValueError> {
		let cursors = self.wal.cursors().unwrap_or_else(|err| {
			panic!(
				"commit log appended head could not be read for the {} checkpoint: {err}",
				self.floor.name()
			)
		});
		Ok(cursors.appended)
	}
}

impl CommitFloor for WalCommitFloor {
	fn position(&self) -> Option<Lsn> {
		self.floor.position()
	}

	fn advance(&self, lsn: Lsn) {
		let cursors = self.wal.cursors().unwrap_or_else(|err| {
			panic!("commit log cursors could not be read for the {} log floor: {err}", self.floor.name())
		});
		let Some(target) = cursors.durable.map(|durable| durable.min(lsn)) else {
			return;
		};
		if self.floor.position().is_some_and(|held| target <= held) {
			return;
		}
		self.floor.advance(target).unwrap_or_else(|err| {
			panic!(
				"commit log floor {} failed to advance to lsn {}: {err}",
				self.floor.name(),
				target.as_u64()
			)
		});
		self.wal.gc().unwrap_or_else(|err| {
			panic!(
				"commit log gc failed after log floor {} reached lsn {}: {err}",
				self.floor.name(),
				target.as_u64()
			)
		});
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::VecDeque,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use reifydb_core::wal::{lsn::Lsn, sync::WalMode};
use reifydb_model::common::{
	CommitVersion,
	progress::{CommitProgress, DurableVersion, WrittenVersion},
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_value::error::ValueError;

use crate::wal::CommitWalImpl;

pub trait VersionProvider: Send + Sync + Clone {
	fn next(&self) -> Result<CommitVersion, ValueError>;
	fn reserve(&self) -> Result<CommitVersion, ValueError>;
	fn publish(&self, version: CommitVersion);
	fn current(&self) -> Result<CommitVersion, ValueError>;
}

pub trait CommitProgressProvider: VersionProvider {
	fn track(&self, version: CommitVersion, lsn: Lsn);
	fn progress(&self) -> Result<CommitProgress, ValueError>;
}

#[derive(Clone)]
pub struct StandardVersionProvider {
	next_version: Arc<AtomicU64>,
	wal: CommitWalImpl,
	tail: Arc<Mutex<Tail>>,
}

struct Tail {
	pairs: VecDeque<(Lsn, CommitVersion)>,
	written: WrittenVersion,
	durable: DurableVersion,
}

impl Tail {
	fn settle(&mut self, synced: Option<Lsn>) {
		while let Some((lsn, version)) = self.pairs.front().copied()
			&& Some(lsn) <= synced
		{
			self.durable = self.durable.max(DurableVersion(version.0));
			self.pairs.pop_front();
		}
		self.written = self.written.max(WrittenVersion(self.durable.0));
	}
}

impl StandardVersionProvider {
	pub fn new(last: CommitVersion, wal: CommitWalImpl) -> Self {
		Self {
			next_version: Arc::new(AtomicU64::new(last.0)),
			wal,
			tail: Arc::new(Mutex::new(Tail {
				pairs: VecDeque::new(),
				written: WrittenVersion(last.0),
				durable: DurableVersion(last.0),
			})),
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

impl CommitProgressProvider for StandardVersionProvider {
	fn track(&self, version: CommitVersion, lsn: Lsn) {
		if self.wal.mode() == WalMode::Off {
			return;
		}
		let synced = self.wal.durable();
		let mut tail = self.tail.lock();
		tail.settle(synced);
		tail.pairs.push_back((lsn, version));
	}

	fn progress(&self) -> Result<CommitProgress, ValueError> {
		let committed = self.current()?;
		let synced = self.wal.durable();
		let appended = self.wal.appended();
		let in_file = self.wal.written();
		let mut tail = self.tail.lock();
		tail.settle(synced);
		let reached = tail.pairs.partition_point(|(lsn, _)| Some(*lsn) <= in_file);
		if let Some((_, version)) = reached.checked_sub(1).and_then(|last| tail.pairs.get(last)).copied() {
			tail.written = tail.written.max(WrittenVersion(version.0));
		}
		if self.wal.mode() != WalMode::Off && tail.pairs.is_empty() && synced >= appended {
			tail.written = tail.written.max(WrittenVersion(committed.0));
			tail.durable = tail.durable.max(DurableVersion(committed.0));
		}
		Ok(CommitProgress {
			committed,
			written: tail.written.min(WrittenVersion(committed.0)),
			durable: tail.durable.min(DurableVersion(committed.0)),
		})
	}
}

#[cfg(test)]
pub mod tests;

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, sync::Arc};

use reifydb_model::common::CommitVersion;
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_value::error::ValueError;

use crate::error::TransactionError;

pub trait QueryDoneUntil {
	fn done_until(&self) -> CommitVersion;
}

#[derive(Debug)]
pub struct VersionLeases {
	inner: Mutex<BTreeMap<CommitVersion, u32>>,
}

impl VersionLeases {
	pub fn new() -> Arc<Self> {
		Arc::new(Self {
			inner: Mutex::new(BTreeMap::new()),
		})
	}

	pub fn try_acquire(
		self: &Arc<Self>,
		version: CommitVersion,
		qdu: CommitVersion,
	) -> Result<VersionLeaseGuard, ValueError> {
		let mut leases = self.inner.lock();
		Self::insert_locked(self, &mut leases, version, qdu)
	}

	pub fn try_acquire_at(
		self: &Arc<Self>,
		version: CommitVersion,
		done_until: &impl QueryDoneUntil,
	) -> Result<VersionLeaseGuard, ValueError> {
		self.try_acquire_with(|| Ok((version, done_until.done_until(), ()))).map(|(guard, ())| guard)
	}

	pub fn restore_at(self: &Arc<Self>, version: CommitVersion) -> VersionLeaseGuard {
		*self.inner.lock().entry(version).or_insert(0) += 1;
		VersionLeaseGuard(Arc::new(VersionLeaseInner {
			leases: self.clone(),
			version,
		}))
	}

	pub fn try_acquire_at_cutoff(
		self: &Arc<Self>,
		done_until: &impl QueryDoneUntil,
	) -> Result<VersionLeaseGuard, ValueError> {
		let mut leases = self.inner.lock();
		let qdu = done_until.done_until();
		let cutoff = leases.keys().next().copied().unwrap_or(CommitVersion(u64::MAX)).min(qdu);
		Self::insert_locked(self, &mut leases, cutoff, qdu)
	}

	pub fn try_acquire_with<F, T>(self: &Arc<Self>, f: F) -> Result<(VersionLeaseGuard, T), ValueError>
	where
		F: FnOnce() -> Result<(CommitVersion, CommitVersion, T), ValueError>,
	{
		let mut leases = self.inner.lock();
		let (version, qdu, extra) = f()?;
		let guard = Self::insert_locked(self, &mut leases, version, qdu)?;
		Ok((guard, extra))
	}

	pub fn active_min(&self) -> Option<CommitVersion> {
		self.inner.lock().keys().next().copied()
	}

	fn insert_locked(
		self_arc: &Arc<Self>,
		leases: &mut BTreeMap<CommitVersion, u32>,
		version: CommitVersion,
		qdu: CommitVersion,
	) -> Result<VersionLeaseGuard, ValueError> {
		let cutoff = leases.keys().next().copied().unwrap_or(CommitVersion(u64::MAX)).min(qdu);
		if version < cutoff {
			return Err(TransactionError::SnapshotVersionEvicted {
				version,
				cutoff,
			}
			.into());
		}
		*leases.entry(version).or_insert(0) += 1;
		Ok(VersionLeaseGuard(Arc::new(VersionLeaseInner {
			leases: self_arc.clone(),
			version,
		})))
	}
}

#[derive(Debug)]
struct VersionLeaseInner {
	leases: Arc<VersionLeases>,
	version: CommitVersion,
}

impl Drop for VersionLeaseInner {
	fn drop(&mut self) {
		let mut map = self.leases.inner.lock();
		if let Some(count) = map.get_mut(&self.version) {
			*count -= 1;
			if *count == 0 {
				map.remove(&self.version);
			}
		}
	}
}

#[derive(Clone, Debug)]
pub struct VersionLeaseGuard(Arc<VersionLeaseInner>);

impl VersionLeaseGuard {
	pub fn version(&self) -> CommitVersion {
		self.0.version
	}
}

#[cfg(test)]
mod tests;

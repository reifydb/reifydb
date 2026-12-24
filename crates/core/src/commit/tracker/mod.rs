// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap},
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use reifydb_model::{common::CommitVersion, delta::Delta, interface::catalog::storage::StorageId, key::any::TaggedKey};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_value::value::partition::Partition;

struct Tracked {
	refs: usize,
	seed: CommitVersion,
	dropped: CommitVersion,
	writes: HashMap<Partition, CommitVersion>,
	order: BTreeSet<(CommitVersion, Partition)>,
}

impl Tracked {
	fn write(&mut self, partition: Partition, version: CommitVersion, entries: usize) {
		match self.writes.get(&partition).copied() {
			Some(held) if held >= version => return,
			Some(held) => {
				self.order.remove(&(held, partition.clone()));
			}
			None => {}
		}
		self.writes.insert(partition.clone(), version);
		self.order.insert((version, partition));
		while self.writes.len() > entries {
			let Some((oldest, evicted)) = self.order.pop_first() else {
				break;
			};
			self.writes.remove(&evicted);
			self.dropped = self.dropped.max(oldest);
		}
	}

	fn last_write(&self, partition: Partition) -> CommitVersion {
		let version_floor = self.seed.max(self.dropped);
		self.writes.get(&partition).map_or(version_floor, |version| (*version).max(version_floor))
	}
}

struct TrackerInner {
	received: CommitVersion,
	storages: HashMap<StorageId, Tracked>,
}

struct TrackerShared {
	inner: Mutex<TrackerInner>,
	released_through: AtomicU64,
	entries: usize,
}

#[derive(Clone)]
pub struct WriteTracker {
	shared: Arc<TrackerShared>,
}

impl WriteTracker {
	pub fn new(entries: usize, seed: CommitVersion) -> Self {
		Self {
			shared: Arc::new(TrackerShared {
				inner: Mutex::new(TrackerInner {
					received: seed,
					storages: HashMap::new(),
				}),
				released_through: AtomicU64::new(seed.0),
				entries: entries.max(1),
			}),
		}
	}

	pub fn detached() -> Self {
		Self::new(1, CommitVersion(0))
	}

	pub fn register(&self, storage: StorageId) -> TrackerLease {
		let mut inner = self.shared.inner.lock();
		let received = inner.received;
		let tracked = inner.storages.entry(storage).or_insert_with(|| Tracked {
			refs: 0,
			seed: received,
			dropped: CommitVersion(0),
			writes: HashMap::new(),
			order: BTreeSet::new(),
		});
		tracked.refs += 1;
		TrackerLease {
			tracker: self.clone(),
			storage,
		}
	}

	pub(crate) fn record(&self, version: CommitVersion, deltas: &[Delta]) {
		let mut inner = self.shared.inner.lock();
		inner.received = inner.received.max(version);
		if inner.storages.is_empty() {
			return;
		}
		let entries = self.shared.entries;
		for delta in deltas {
			let (storage, partition) = match delta.key() {
				TaggedKey::PartitionedRow(key) => (key.storage, Some(key.partition.clone())),
				TaggedKey::Row(key) => (key.storage, None),
				TaggedKey::SeriesRow(key) => (key.storage, None),
				TaggedKey::PartitionedSeriesRow(key) => (key.storage, None),
				TaggedKey::SortedViewRow(key) => (key.storage, None),
				TaggedKey::PartitionedSortedViewRow(key) => (key.storage, None),
				_ => continue,
			};
			let Some(tracked) = inner.storages.get_mut(&storage) else {
				continue;
			};
			match partition {
				Some(partition) => tracked.write(partition, version, entries),
				None => tracked.dropped = tracked.dropped.max(version),
			}
		}
	}

	pub(crate) fn release(&self, version: CommitVersion) {
		self.shared.released_through.fetch_max(version.0, Ordering::Release);
	}

	fn unregister(&self, storage: StorageId) {
		let mut inner = self.shared.inner.lock();
		let Some(tracked) = inner.storages.get_mut(&storage) else {
			return;
		};
		tracked.refs -= 1;
		if tracked.refs == 0 {
			inner.storages.remove(&storage);
		}
	}
}

pub struct TrackerLease {
	tracker: WriteTracker,
	storage: StorageId,
}

impl TrackerLease {
	pub fn released_through(&self) -> CommitVersion {
		CommitVersion(self.tracker.shared.released_through.load(Ordering::Acquire))
	}

	pub fn last_writes(&self, partitions: &[Partition]) -> Vec<CommitVersion> {
		let inner = self.tracker.shared.inner.lock();
		let tracked = inner.storages.get(&self.storage).unwrap_or_else(|| {
			panic!("a held lease on storage {:?} must keep its registration", self.storage)
		});
		partitions.iter().map(|partition| tracked.last_write(partition.clone())).collect()
	}
}

impl Drop for TrackerLease {
	fn drop(&mut self) {
		self.tracker.unregister(self.storage);
	}
}

#[cfg(test)]
mod tests;

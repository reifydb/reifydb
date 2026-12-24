// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, HashMap};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::commit::tracker::TrackerLease;
use reifydb_model::common::CommitVersion;
use reifydb_value::value::{partition::Partition, row_number::RowNumber};

use crate::transaction::LookupAt;

pub(crate) type CachedRow = Option<(RowNumber, EncodedBytes)>;

struct Cached {
	stamp: u64,
	version: CommitVersion,
	row: CachedRow,
}

pub(crate) struct LookupCache {
	entries: usize,
	rows: HashMap<Partition, Cached>,
	order: BTreeMap<u64, Partition>,
	next: u64,
}

impl LookupCache {
	pub(crate) fn new(entries: usize) -> Self {
		Self {
			entries: entries.max(1),
			rows: HashMap::new(),
			order: BTreeMap::new(),
			next: 0,
		}
	}

	pub(crate) fn hits(
		&self,
		lease: &TrackerLease,
		at: LookupAt,
		version_floor: Option<CommitVersion>,
		partitions: &[Partition],
	) -> Vec<Option<CachedRow>> {
		let (read, seen) = match at {
			LookupAt::Commit(wanted) => (wanted, wanted),
			LookupAt::Layered {
				base,
				commit,
				..
			} => (base, commit),
		};
		let mut hits = vec![None; partitions.len()];
		if version_floor.is_some_and(|version_floor| read < version_floor) {
			return hits;
		}
		let released_through = lease.released_through();
		let held: Vec<(usize, &Cached)> = partitions
			.iter()
			.enumerate()
			.filter_map(|(at, partition)| self.rows.get(partition).map(|cached| (at, cached)))
			.filter(|(_, cached)| cached.version.max(seen) <= released_through)
			.collect();
		if held.is_empty() {
			return hits;
		}
		let asked: Vec<Partition> = held.iter().map(|(at, _)| partitions[*at].clone()).collect();
		for ((at, cached), last) in held.into_iter().zip(lease.last_writes(&asked)) {
			if last <= cached.version.min(read) {
				hits[at] = Some(cached.row.clone());
			}
		}
		hits
	}

	pub(crate) fn store(&mut self, version: CommitVersion, partition: Partition, row: CachedRow) {
		if let Some(held) = self.rows.get(&partition) {
			if held.version >= version {
				return;
			}
			self.order.remove(&held.stamp);
		}
		let stamp = self.next;
		self.next += 1;
		self.order.insert(stamp, partition.clone());
		self.rows.insert(
			partition,
			Cached {
				stamp,
				version,
				row,
			},
		);
		while self.rows.len() > self.entries {
			let Some((_, oldest)) = self.order.pop_first() else {
				break;
			};
			self.rows.remove(&oldest);
		}
	}
}

#[cfg(test)]
mod tests;

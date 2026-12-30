// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, hash::BuildHasherDefault};

use reifydb_core::wal::lsn::Lsn;
use reifydb_model::{common::CommitVersion, key::any::TaggedKey, util::bloom::hash_item};

use crate::multi::{
	conflict::{ConflictManager, PartitionMember},
	oracle::{
		CommittedTxn, CommittedWindow, ModifiedKeyIndex, OracleState, WINDOW_KEY_CAPACITY,
		WINDOW_KEY_CAPACITY_MAX, note_lsn,
	},
};

impl ModifiedKeyIndex {
	pub(crate) fn with_capacity(capacity: usize) -> Self {
		Self {
			hashes: HashSet::with_capacity_and_hasher(
				capacity.clamp(WINDOW_KEY_CAPACITY, WINDOW_KEY_CAPACITY_MAX),
				BuildHasherDefault::default(),
			),
		}
	}

	pub(crate) fn len(&self) -> usize {
		self.hashes.len()
	}

	#[inline]
	fn insert(&mut self, key: &TaggedKey) {
		self.hashes.insert(hash_item(key));
	}

	fn insert_member(&mut self, member: &PartitionMember) {
		self.hashes.insert(hash_item(member));
	}

	#[inline]
	fn might_contain_hash(&self, hash: u64) -> bool {
		self.hashes.contains(&hash)
	}
}

impl CommittedWindow {
	pub(crate) fn new(version_min: CommitVersion, key_capacity: usize) -> Self {
		Self {
			transactions: Vec::with_capacity(200),
			modified_keys: ModifiedKeyIndex::with_capacity(key_capacity),
			merged_keys: ModifiedKeyIndex::with_capacity(0),
			version_max: version_min,
		}
	}

	fn add_transaction(&mut self, txn: CommittedTxn) {
		self.version_max = self.version_max.max(txn.version);

		if let Some(ref conflicts) = txn.conflict_manager {
			for key in conflicts.get_write_keys() {
				self.modified_keys.insert(key);
			}
			for key in conflicts.get_merge_keys() {
				self.merged_keys.insert(key);
			}
			for member in conflicts.get_member_writes() {
				self.modified_keys.insert_member(member);
			}
		}

		self.transactions.push(txn);
	}

	pub(crate) fn might_have_key_hash(&self, hash: u64) -> bool {
		self.modified_keys.might_contain_hash(hash) || self.merged_keys.might_contain_hash(hash)
	}

	pub(crate) fn might_have_written_hash(&self, hash: u64) -> bool {
		self.modified_keys.might_contain_hash(hash)
	}

	pub(crate) fn version_max(&self) -> CommitVersion {
		self.version_max
	}
}

impl OracleState {
	pub(crate) fn note_lsn(&mut self, version: CommitVersion, lsn: Lsn, step: u64) {
		note_lsn(&mut self.lsns, version, lsn, step);
	}

	pub(crate) fn lsn_through(&mut self, version: CommitVersion) -> Option<Lsn> {
		let found = self.lsns.partition_point(|(noted, _)| *noted <= version);
		if found == 0 {
			return None;
		}
		self.lsns.drain(..found - 1);
		self.lsns.front().map(|(_, lsn)| *lsn)
	}

	pub(crate) fn add_committed_transaction(
		&mut self,
		version: CommitVersion,
		conflicts: ConflictManager,
		window_size: u64,
	) {
		let window_size = window_size.max(1);
		let window_start = CommitVersion((version.0 / window_size) * window_size);

		let key_capacity =
			self.time_windows.last_key_value().map_or(0, |(_, window)| window.modified_keys.len());
		let window = self
			.time_windows
			.entry(window_start)
			.or_insert_with(|| CommittedWindow::new(window_start, key_capacity));

		let txn = CommittedTxn {
			version,
			conflict_manager: Some(conflicts),
		};

		window.add_transaction(txn);
	}
}

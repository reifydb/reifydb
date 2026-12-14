// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::btree_map::Entry, mem};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::key::operator::{state::group::GroupId, traits::Keyspace};
use reifydb_value::byte_size::ByteSize;

use crate::resident::bucket::write::{
	Staged, StandardBucket, WriteEntry,
	partition::{Partition, PendingRow},
};

impl<K: Keyspace> StandardBucket<K> {
	pub fn record(&mut self, group: GroupId, suffix: K::Suffix, post: Option<EncodedPodRow>) {
		self.write(group, suffix, post, false);
	}

	pub fn record_fresh(&mut self, group: GroupId, suffix: K::Suffix, post: Option<EncodedPodRow>) {
		self.write(group, suffix, post, true);
	}

	fn write(&mut self, group: GroupId, suffix: K::Suffix, post: Option<EncodedPodRow>, fresh: bool) {
		if let Entry::Vacant(entry) = self.partitions.entry(group) {
			entry.insert(Partition::new());
			self.bytes = self.bytes.saturating_add(Self::group_bytes());
		}
		let generations = self.generations();
		let active = self.active_generation;
		let partition = self.partitions.get_mut(&group).expect("the partition was just inserted");
		let incoming = WriteEntry::bytes_of(&post);
		let tombstone = post.is_none();
		let (target, other) = match post.is_some() {
			true => (&mut partition.live, &mut partition.deleted),
			false => (&mut partition.deleted, &mut partition.live),
		};
		let appended = self.pending.len();
		let mut slot = appended;
		let mut uncharge = ByteSize::ZERO;
		let outgoing = match target.get_mut(&suffix) {
			Some(entry) => {
				let outgoing = entry.row_bytes();
				let staged = generations.staged(entry);
				match staged.is_dirty() {
					true => {
						uncharge = outgoing.saturating_add(Self::suffix_bytes());
						slot = entry.slot;
					}
					false => entry.slot = slot,
				}
				if tombstone {
					match staged {
						Staged::Clean => self.tombstones -= 1,
						Staged::Flushing => self.frozen_tombstones -= 1,
						Staged::Never | Staged::Dirty => {}
					}
				}
				entry.post = post.clone();
				entry.generation = active;
				entry.never = staged.is_collapsible();
				entry.touch();
				outgoing
			}
			None => match other.remove(&suffix) {
				Some(moved) => {
					let staged = generations.staged(&moved);
					if staged.is_dirty() {
						uncharge = moved.row_bytes().saturating_add(Self::suffix_bytes());
						slot = moved.slot;
					}
					if !tombstone {
						match staged {
							Staged::Clean => self.tombstones -= 1,
							Staged::Flushing => self.frozen_tombstones -= 1,
							Staged::Never | Staged::Dirty => {}
						}
					}
					target.insert(
						suffix.clone(),
						WriteEntry::new(post.clone(), active, slot, staged.is_collapsible()),
					);
					moved.row_bytes()
				}
				None => {
					target.insert(
						suffix.clone(),
						WriteEntry::new(post.clone(), active, slot, fresh),
					);
					self.bytes = self.bytes.saturating_add(Self::suffix_bytes());
					self.entries += 1;
					ByteSize::ZERO
				}
			},
		};
		let dirtied = slot == appended;
		if dirtied && partition.add_dirty(active) {
			self.dirty_groups += 1;
		}
		let replaced = match dirtied {
			true => {
				self.pending.push(PendingRow {
					group,
					suffix,
					post,
				});
				None
			}
			false => Some(mem::replace(&mut self.pending[slot].post, post)),
		};
		match (tombstone, matches!(replaced, Some(None))) {
			(true, false) => self.pending_tombstones += 1,
			(false, true) => self.pending_tombstones -= 1,
			(true, true) | (false, false) => {}
		}
		self.dirty_bytes = self
			.dirty_bytes
			.saturating_sub(uncharge)
			.saturating_add(incoming.saturating_add(Self::suffix_bytes()));
		self.bytes = self.bytes.saturating_sub(outgoing).saturating_add(incoming);
	}

	pub fn erase(&mut self, group: GroupId, suffix: &K::Suffix) -> bool {
		let generations = self.generations();
		let active = self.active_generation;
		let Some(partition) = self.partitions.get_mut(&group) else {
			return false;
		};
		if !partition.get(suffix).is_some_and(|entry| generations.staged(entry).is_collapsible()) {
			return false;
		}
		let entry = match partition.live.remove(suffix) {
			Some(entry) => entry,
			None => partition.deleted.remove(suffix).expect("the entry was just observed"),
		};
		self.entries -= 1;
		if partition.remove_dirty(active) {
			self.dirty_groups -= 1;
		}
		self.dirty_bytes =
			self.dirty_bytes.saturating_sub(Self::suffix_bytes()).saturating_sub(entry.row_bytes());
		self.bytes = self.bytes.saturating_sub(Self::suffix_bytes()).saturating_sub(entry.row_bytes());
		if partition.is_empty() {
			self.partitions.remove(&group);
			self.bytes = self.bytes.saturating_sub(Self::group_bytes());
		}
		self.unstage(entry.slot);
		true
	}

	fn unstage(&mut self, slot: usize) {
		if self.pending.swap_remove(slot).post.is_none() {
			self.pending_tombstones -= 1;
		}
		let Some(moved) = self.pending.get(slot) else {
			return;
		};
		self.partitions
			.get_mut(&moved.group)
			.and_then(|partition| partition.get_mut(&moved.suffix))
			.expect("a pending row keeps its entry resident")
			.slot = slot;
	}
}

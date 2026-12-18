// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod bucket_impl;
mod partition;
mod record;

use std::{
	cell::Cell,
	collections::BTreeMap,
	mem::{self, size_of},
	ops::RangeBounds,
	sync::atomic::{AtomicBool, Ordering},
};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::{state::group::GroupId, traits::Keyspace},
};
use reifydb_value::{byte_size::ByteSize, reifydb_assertions};

use crate::resident::bucket::{
	FrozenRows,
	write::partition::{FrozenBucket, Partition, PendingRow},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Staged {
	Never,
	Flushing,
	Dirty,
	Clean,
}

impl Staged {
	pub fn is_dirty(self) -> bool {
		matches!(self, Self::Never | Self::Dirty)
	}

	pub fn is_collapsible(self) -> bool {
		matches!(self, Self::Never)
	}
}

#[derive(Debug, Clone, Copy)]
struct Generations {
	settled: u32,
	frozen: u32,
}

impl Generations {
	fn staged(self, entry: &WriteEntry) -> Staged {
		if entry.generation <= self.settled {
			Staged::Clean
		} else if entry.generation <= self.frozen {
			Staged::Flushing
		} else if entry.never {
			Staged::Never
		} else {
			Staged::Dirty
		}
	}
}

#[derive(Debug)]
pub struct WriteEntry {
	pub post: Option<EncodedPodRow>,
	generation: u32,
	slot: usize,
	never: bool,
	referenced: AtomicBool,
}

impl Clone for WriteEntry {
	fn clone(&self) -> Self {
		Self {
			post: self.post.clone(),
			generation: self.generation,
			slot: self.slot,
			never: self.never,
			referenced: AtomicBool::new(self.referenced.load(Ordering::Relaxed)),
		}
	}
}

impl PartialEq for WriteEntry {
	fn eq(&self, other: &Self) -> bool {
		self.post == other.post && self.generation == other.generation && self.never == other.never
	}
}

impl Eq for WriteEntry {}

impl WriteEntry {
	fn new(post: Option<EncodedPodRow>, generation: u32, slot: usize, never: bool) -> Self {
		Self {
			post,
			generation,
			slot,
			never,
			referenced: AtomicBool::new(true),
		}
	}

	pub fn touch(&self) {
		self.referenced.store(true, Ordering::Relaxed);
	}

	fn take_reference(&self) -> bool {
		self.referenced.swap(false, Ordering::Relaxed)
	}

	fn row_bytes(&self) -> ByteSize {
		Self::bytes_of(&self.post)
	}

	fn bytes_of(post: &Option<EncodedPodRow>) -> ByteSize {
		post.as_ref().map_or(ByteSize::ZERO, |row| ByteSize::from_bytes(row.len() as u64))
	}
}

pub struct StandardBucket<K: Keyspace> {
	operator: OperatorId,
	partitions: BTreeMap<GroupId, Partition<K>>,
	bytes: ByteSize,
	entries: usize,
	tombstones: usize,
	pending: Vec<PendingRow<K>>,
	pending_tombstones: usize,
	frozen_tombstones: usize,
	dirty_bytes: ByteSize,
	dirty_groups: usize,
	active_generation: u32,
	frozen_generation: u32,
	settled_generation: u32,
	evicted: Vec<WriteEntry>,
}

impl<K: Keyspace> StandardBucket<K> {
	pub fn new(operator: OperatorId) -> Self {
		Self {
			operator,
			partitions: BTreeMap::new(),
			bytes: ByteSize::ZERO,
			entries: 0,
			tombstones: 0,
			pending: Vec::new(),
			pending_tombstones: 0,
			frozen_tombstones: 0,
			dirty_bytes: ByteSize::ZERO,
			dirty_groups: 0,
			active_generation: 1,
			frozen_generation: 0,
			settled_generation: 0,
			evicted: Vec::new(),
		}
	}

	fn generations(&self) -> Generations {
		Generations {
			settled: self.settled_generation,
			frozen: self.frozen_generation,
		}
	}

	pub fn staged_of(&self, entry: &WriteEntry) -> Staged {
		self.generations().staged(entry)
	}

	pub fn operator(&self) -> OperatorId {
		self.operator
	}

	fn suffix_bytes() -> ByteSize {
		ByteSize::from_bytes(size_of::<K::Suffix>() as u64)
	}

	fn group_bytes() -> ByteSize {
		ByteSize::from_bytes(size_of::<GroupId>() as u64)
	}

	pub fn len(&self) -> usize {
		self.entries
	}

	pub fn tombstone_len(&self) -> usize {
		self.tombstones
	}

	pub fn is_empty(&self) -> bool {
		self.entries == 0
	}

	pub fn footprint(&self) -> ByteSize {
		self.bytes
	}

	pub fn dirty_len(&self) -> usize {
		self.pending.len()
	}

	pub fn dirty_footprint(&self) -> ByteSize {
		self.dirty_bytes.saturating_add(Self::group_bytes() * self.dirty_groups as u64)
	}

	pub fn freeze(&mut self) -> Option<(Box<dyn FrozenRows>, usize, ByteSize)> {
		if self.pending.is_empty() {
			return None;
		}
		reifydb_assertions! {
			assert_eq!(
				self.frozen_generation, self.settled_generation,
				"operator {} froze a second generation before the previous one settled, so the rows of generation {} would read as clean without reaching the device",
				self.operator.0, self.frozen_generation
			);
		}
		let count = self.pending.len();
		let bytes = self.dirty_footprint();
		let rows = mem::take(&mut self.pending);
		self.dirty_groups = 0;
		self.frozen_tombstones = mem::take(&mut self.pending_tombstones);
		self.dirty_bytes = ByteSize::ZERO;
		self.frozen_generation = self.active_generation;
		self.active_generation += 1;
		Some((
			Box::new(FrozenBucket::<K> {
				rows,
			}),
			count,
			bytes,
		))
	}

	pub fn evict_clean(&mut self, bytes: &mut ByteSize, tombstones: &mut usize) -> (usize, ByteSize) {
		let remaining_bytes = Cell::new(*bytes);
		let remaining_tombstones = Cell::new(*tombstones);
		let evicted = Cell::new(0usize);
		let evicted_tombstones = Cell::new(0usize);
		let freed = Cell::new(ByteSize::ZERO);
		let suffix_cost = Self::suffix_bytes();
		let group_cost = Self::group_bytes();
		let generations = self.generations();
		let paid = |tombstone: bool| {
			remaining_bytes.get().as_bytes() == 0 && (!tombstone || remaining_tombstones.get() == 0)
		};
		let evict = |entry: &mut WriteEntry, tombstone: bool| {
			if !matches!(generations.staged(entry), Staged::Clean) || entry.take_reference() {
				return false;
			}
			let cost = entry.row_bytes().saturating_add(suffix_cost);
			freed.set(freed.get().saturating_add(cost));
			remaining_bytes.set(remaining_bytes.get().saturating_sub(cost));
			if tombstone {
				remaining_tombstones.set(remaining_tombstones.get().saturating_sub(1));
				evicted_tombstones.set(evicted_tombstones.get() + 1);
			}
			evicted.set(evicted.get() + 1);
			true
		};
		let mut emptied = Vec::new();
		let mut removed = Vec::new();
		for (group, partition) in self.partitions.iter_mut() {
			if paid(true) {
				break;
			}
			if !paid(false) {
				for (_, entry) in partition.live.extract_if(.., |_, entry| evict(entry, false)) {
					removed.push(entry);
					if paid(false) {
						break;
					}
				}
			}
			if !paid(true) {
				for (_, entry) in partition.deleted.extract_if(.., |_, entry| evict(entry, true)) {
					removed.push(entry);
					if paid(true) {
						break;
					}
				}
			}
			if partition.is_empty() {
				freed.set(freed.get().saturating_add(group_cost));
				remaining_bytes.set(remaining_bytes.get().saturating_sub(group_cost));
				emptied.push(*group);
			}
		}
		for group in emptied {
			self.partitions.remove(&group);
		}
		self.evicted.append(&mut removed);
		*bytes = remaining_bytes.get();
		*tombstones = remaining_tombstones.get();
		self.entries -= evicted.get();
		self.tombstones -= evicted_tombstones.get();
		self.bytes = self.bytes.saturating_sub(freed.get());
		(evicted.get(), freed.get())
	}

	pub fn settle_flushing(&mut self) {
		self.settled_generation = self.frozen_generation;
		self.tombstones += mem::take(&mut self.frozen_tombstones);
	}

	pub fn forget_clean_rows(&mut self) -> (usize, ByteSize) {
		let generations = self.generations();
		let clean: Vec<(GroupId, K::Suffix)> = self
			.partitions
			.iter()
			.flat_map(|(group, partition)| {
				partition
					.live
					.iter()
					.filter(|(_, entry)| matches!(generations.staged(entry), Staged::Clean))
					.map(|(suffix, _)| (*group, suffix.clone()))
			})
			.collect();
		let (mut entries, mut freed) = (0usize, ByteSize::ZERO);
		for (group, suffix) in clean {
			let (e, f) = self.forget_clean_row(group, &suffix);
			entries += e;
			freed = freed.saturating_add(f);
		}
		(entries, freed)
	}

	pub fn forget_clean_row(&mut self, group: GroupId, suffix: &K::Suffix) -> (usize, ByteSize) {
		let generations = self.generations();
		let Some(partition) = self.partitions.get_mut(&group) else {
			return (0, ByteSize::ZERO);
		};
		let Some(entry) = partition.live.get(suffix) else {
			return (0, ByteSize::ZERO);
		};
		if !matches!(generations.staged(entry), Staged::Clean) {
			return (0, ByteSize::ZERO);
		}
		let mut freed = entry.row_bytes().saturating_add(Self::suffix_bytes());
		partition.live.remove(suffix);
		if partition.is_empty() {
			self.partitions.remove(&group);
			freed = freed.saturating_add(Self::group_bytes());
		}
		self.entries -= 1;
		self.bytes = self.bytes.saturating_sub(freed);
		(1, freed)
	}

	pub fn forget_group(&mut self, group: GroupId) -> (usize, usize, ByteSize) {
		if self.partitions.get(&group).is_some_and(|partition| partition.is_dirty(self.active_generation)) {
			return (0, 0, ByteSize::ZERO);
		}
		let generations = self.generations();
		let Some(partition) = self.partitions.remove(&group) else {
			return (0, 0, ByteSize::ZERO);
		};
		let mut entries = 0usize;
		let mut tombstones = 0usize;
		let mut freed = Self::group_bytes();
		for entry in partition.live.values() {
			entries += 1;
			freed = freed.saturating_add(entry.row_bytes()).saturating_add(Self::suffix_bytes());
		}
		for entry in partition.deleted.values() {
			entries += 1;
			if matches!(generations.staged(entry), Staged::Clean) {
				tombstones += 1;
			}
			freed = freed.saturating_add(entry.row_bytes()).saturating_add(Self::suffix_bytes());
		}
		self.entries -= entries;
		self.tombstones -= tombstones;
		self.bytes = self.bytes.saturating_sub(freed);
		(entries, tombstones, freed)
	}

	pub fn get(&self, group: GroupId, suffix: &K::Suffix) -> Option<&WriteEntry> {
		self.partitions.get(&group)?.get(suffix)
	}

	pub fn range<R: RangeBounds<K::Suffix>>(
		&self,
		group: GroupId,
		bounds: R,
	) -> impl DoubleEndedIterator<Item = (&K::Suffix, &WriteEntry)> {
		self.partitions.get(&group).map(|partition| partition.live.range(bounds)).into_iter().flatten()
	}

	pub fn last(&self, group: GroupId) -> Option<(&K::Suffix, &WriteEntry)> {
		let partition = self.partitions.get(&group)?;
		match (partition.live.last_key_value(), partition.deleted.last_key_value()) {
			(None, None) => None,
			(Some(live), None) => Some(live),
			(None, Some(deleted)) => Some(deleted),
			(Some(live), Some(deleted)) => match live.0 >= deleted.0 {
				true => Some(live),
				false => Some(deleted),
			},
		}
	}

	pub fn entries(&self) -> impl Iterator<Item = (GroupId, &K::Suffix, &WriteEntry)> {
		self.partitions.iter().rev().flat_map(|(group, partition)| {
			partition.merged().map(move |(suffix, entry)| (*group, suffix, entry))
		})
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod batch_entries;

use std::{
	collections::BTreeMap,
	mem::{self, size_of},
	ops::RangeBounds,
};

use batch_entries::BatchEntries;
use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_core::{
	key::{any::TaggedKey, bound::TaggedKeyBound},
	metrics::heap::HeapSize,
};
use reifydb_value::byte_size::ByteSize;

use crate::multi::types::DeltaEntry;

const SLOT_COPIES_PER_ENTRY: usize = 2;

pub(crate) const ENTRY_OVERHEAD: usize = SLOT_COPIES_PER_ENTRY * (size_of::<EncodedKey>() + size_of::<EncodedBytes>());

pub(crate) const BATCH_SIZE_MAX: ByteSize = ByteSize::from_gib(1);

#[derive(Debug, Default, Clone)]
pub struct PendingWrites {
	entries: Vec<DeltaEntry>,

	index: BTreeMap<TaggedKeyBound, u32>,
}

impl PendingWrites {
	pub fn new() -> Self {
		Self {
			entries: Vec::new(),
			index: BTreeMap::new(),
		}
	}

	#[inline]
	pub fn is_empty(&self) -> bool {
		self.index.is_empty()
	}

	#[inline]
	pub fn len(&self) -> usize {
		self.index.len()
	}

	#[inline]
	pub fn batch_size_max(&self) -> ByteSize {
		BATCH_SIZE_MAX
	}

	#[inline]
	pub fn batch_entries_max(&self) -> BatchEntries {
		BatchEntries::MAX
	}

	#[inline]
	pub fn estimate_size(&self, entry: &DeltaEntry) -> ByteSize {
		let payload = entry.key().heap_size() + entry.bytes().map_or(0, |row| row.len());
		ByteSize::from_bytes((ENTRY_OVERHEAD + payload) as u64)
	}

	#[inline]
	fn entry_at(&self, slot: u32) -> Option<&DeltaEntry> {
		self.entries.get(slot as usize)
	}

	#[inline]
	pub fn get(&self, key: &TaggedKey) -> Option<&DeltaEntry> {
		self.index.get(&TaggedKeyBound::Key(key.clone())).and_then(|slot| self.entry_at(*slot))
	}

	pub fn insert(&mut self, value: DeltaEntry) -> Option<DeltaEntry> {
		let key = TaggedKeyBound::Key(value.key().clone());

		if let Some(&slot) = self.index.get(&key) {
			return self.entries.get_mut(slot as usize).map(|entry| mem::replace(entry, value));
		}

		let slot = self.entries.len() as u32;
		self.entries.push(value);
		self.index.insert(key, slot);
		None
	}

	pub fn rollback(&mut self) {
		self.entries.clear();
		self.index.clear();
	}

	pub fn range<R>(&self, range: R) -> impl DoubleEndedIterator<Item = (&TaggedKeyBound, &DeltaEntry)> + '_
	where
		R: RangeBounds<TaggedKeyBound>,
	{
		self.index.range(range).filter_map(|(key, slot)| self.entry_at(*slot).map(|entry| (key, entry)))
	}
}

#[cfg(test)]
pub mod tests;

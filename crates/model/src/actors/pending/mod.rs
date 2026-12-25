// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod walk;

use std::{
	collections::{BTreeMap, btree_map},
	mem::{replace, take},
	ops::{Bound, RangeBounds},
};

use reifydb_codec::{
	key::{encode_u8, encoded::EncodedKey},
	row::bytes::EncodedBytes,
};
use reifydb_value::value::{partition::Partition, row_number::RowNumber};
use walk::{BelowWrites, Layers, PendingRange, RowsOrdered};

use crate::{
	delta::RemoveVisibility,
	interface::catalog::{flow::OperatorId, id::buffer::QueueId},
	key::{operator::state::group::GroupId, tag::KeyTag},
};

#[derive(Debug, Clone, PartialEq)]
pub enum PendingWrite {
	Set(EncodedBytes),
	Remove {
		announce: RemoveVisibility,
	},
}

#[derive(Debug, Clone, PartialEq)]
pub struct PendingQueueItem {
	pub queue: QueueId,
	pub partition: Partition,
	pub key_hash: Option<u64>,
	pub row_number: RowNumber,
	pub encoded: EncodedBytes,
}

#[derive(Debug, Clone)]
pub(crate) struct RowEntry {
	key: EncodedKey,
	write: PendingWrite,
	absent: bool,
}

#[derive(Debug, Default, Clone)]
pub struct Pending {
	state: BTreeMap<EncodedKey, PendingWrite>,
	entries: Vec<RowEntry>,
	index: BTreeMap<EncodedKey, usize>,
	pre: BTreeMap<EncodedKey, bool>,
	stored: BTreeMap<EncodedKey, Option<EncodedBytes>>,
	queue_items: Vec<PendingQueueItem>,
	forgets: Vec<(OperatorId, GroupId)>,
	below: Vec<Pending>,
	below_index: BTreeMap<EncodedKey, usize>,
	bytes: usize,
}

impl Pending {
	pub fn new() -> Self {
		Self {
			state: BTreeMap::new(),
			entries: Vec::new(),
			index: BTreeMap::new(),
			pre: BTreeMap::new(),
			stored: BTreeMap::new(),
			queue_items: Vec::new(),
			forgets: Vec::new(),
			below: Vec::new(),
			below_index: BTreeMap::new(),
			bytes: 0,
		}
	}

	pub fn push_layer(&mut self) {
		let mut below = take(&mut self.below);
		let mut below_index = take(&mut self.below_index);
		let layer = take(self);
		let at = below.len();
		for key in layer.state.keys().chain(layer.index.keys()) {
			below_index.insert(key.clone(), at);
		}
		below.push(layer);
		self.below = below;
		self.below_index = below_index;
	}

	pub fn into_layers(mut self) -> Vec<Pending> {
		let mut layers = take(&mut self.below);
		self.below_index.clear();
		layers.push(self);
		layers
	}

	pub fn merged(layers: Vec<Pending>) -> Pending {
		let mut merged = Pending::new();
		for layer in layers.into_iter().flat_map(Pending::into_layers) {
			let classified: Vec<(EncodedKey, bool)> = layer
				.pre
				.into_iter()
				.filter(|(key, _)| is_state_key(key) || merged.own_write_at(key).is_none())
				.collect();
			merged.put(layer.state.into_iter().collect());
			for entry in layer.entries {
				merged.put_row(entry.key, entry.write, entry.absent);
			}
			for (key, pre) in classified {
				merged.pre.entry(key).or_insert(pre);
			}
			for (key, row) in layer.stored {
				merged.remember(key, row);
			}
			merged.queue_items.extend(layer.queue_items);
			merged.forgets.extend(layer.forgets);
		}
		merged
	}

	fn layers(&self) -> Layers<'_> {
		Layers {
			below: self.below.iter(),
			top: Some(self),
		}
	}

	pub fn admit_queue_items(&mut self, items: impl IntoIterator<Item = PendingQueueItem>) {
		self.queue_items.extend(items);
	}

	pub fn queue_items(&self) -> &[PendingQueueItem] {
		&self.queue_items
	}

	pub fn forget_at_flush(&mut self, operator: OperatorId, groups: &[GroupId]) {
		self.forgets.extend(groups.iter().map(|group| (operator, *group)));
	}

	pub fn forgets(&self) -> &[(OperatorId, GroupId)] {
		&self.forgets
	}

	pub fn classify(&mut self, key: EncodedKey, exists: bool) {
		self.pre.entry(key).or_insert(exists);
	}

	pub fn pre_at(&self, key: &EncodedKey) -> Option<bool> {
		self.pre.get(key)
			.copied()
			.or_else(|| self.index.get(key).filter(|slot| self.entries[**slot].absent).map(|_| false))
	}

	pub fn remember(&mut self, key: EncodedKey, row: Option<EncodedBytes>) {
		self.stored.entry(key).or_insert(row);
	}

	pub fn stored_at(&self, key: &EncodedKey) -> Option<Option<&EncodedBytes>> {
		self.stored.get(key).map(Option::as_ref)
	}

	pub fn put(&mut self, writes: Vec<(EncodedKey, PendingWrite)>) {
		for (key, write) in writes {
			if is_state_key(&key) {
				self.put_state(key, write);
			} else {
				self.put_row(key, write, false);
			}
		}
	}

	pub fn put_absent(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) {
		assert_eq!(keys.len(), rows.len(), "Pending::put_absent keys/rows length mismatch");
		for (key, row) in keys.into_iter().zip(rows) {
			let write = PendingWrite::Set(row);
			if is_state_key(&key) {
				if self.write_at(&key).is_none() {
					self.classify(key.clone(), false);
				}
				self.put_state(key, write);
			} else {
				let absent = !self.below_index.contains_key(&key);
				self.put_row(key, write, absent);
			}
		}
	}

	fn put_state(&mut self, key: EncodedKey, write: PendingWrite) {
		let key_bytes = key.len();
		self.bytes += key_bytes + write_bytes(&write);
		if let Some(replaced) = self.state.insert(key, write) {
			self.bytes -= key_bytes + write_bytes(&replaced);
		}
	}

	fn put_row(&mut self, key: EncodedKey, write: PendingWrite, absent: bool) {
		self.bytes += write_bytes(&write);
		match self.index.entry(key) {
			btree_map::Entry::Occupied(slot) => {
				let replaced = replace(&mut self.entries[*slot.get()].write, write);
				self.bytes -= write_bytes(&replaced);
			}
			btree_map::Entry::Vacant(slot) => {
				let key = slot.key().clone();
				self.bytes += key.len();
				slot.insert(self.entries.len());
				self.entries.push(RowEntry {
					key,
					write,
					absent,
				});
			}
		}
	}

	pub fn bytes(&self) -> usize {
		self.layers().map(|layer| layer.bytes).sum()
	}

	pub fn write_at(&self, key: &EncodedKey) -> Option<&PendingWrite> {
		self.own_write_at(key).or_else(|| self.below_write_at(key))
	}

	fn below_write_at(&self, key: &EncodedKey) -> Option<&PendingWrite> {
		let at = *self.below_index.get(key)?;
		self.below[at].own_write_at(key)
	}

	fn below_range<R>(&self, range: &R) -> BelowWrites<'_>
	where
		R: RangeBounds<EncodedKey>,
	{
		BelowWrites {
			below: &self.below,
			keys: self.below_index.range::<EncodedKey, _>((range.start_bound(), range.end_bound())),
		}
	}

	fn own_write_at(&self, key: &EncodedKey) -> Option<&PendingWrite> {
		if is_state_key(key) {
			self.state.get(key)
		} else {
			self.index.get(key).map(|slot| &self.entries[*slot].write)
		}
	}

	pub fn insert(&mut self, keys: Vec<EncodedKey>, values: Vec<EncodedBytes>) {
		assert_eq!(keys.len(), values.len(), "Pending::insert keys/values length mismatch");
		self.put(keys.into_iter().zip(values).map(|(k, v)| (k, PendingWrite::Set(v))).collect());
	}

	pub fn remove(&mut self, keys: Vec<EncodedKey>) {
		self.put(keys
			.into_iter()
			.map(|k| {
				(
					k,
					PendingWrite::Remove {
						announce: RemoveVisibility::Announced,
					},
				)
			})
			.collect());
	}

	pub fn remove_silent(&mut self, key: EncodedKey) {
		self.put(vec![(
			key,
			PendingWrite::Remove {
				announce: RemoveVisibility::Silent,
			},
		)]);
	}

	pub fn remove_unobserved(&mut self, key: EncodedKey) {
		self.put(vec![(
			key,
			PendingWrite::Remove {
				announce: RemoveVisibility::Unobserved,
			},
		)]);
	}

	pub fn contains_key(&self, key: &EncodedKey) -> bool {
		self.write_at(key).is_some()
	}

	pub fn is_empty(&self) -> bool {
		self.layers()
			.all(|layer| layer.state.is_empty() && layer.entries.is_empty() && layer.forgets.is_empty())
	}

	pub fn is_empty_except(&self, ignored: impl Fn(&EncodedKey) -> bool) -> bool {
		self.layers().all(|layer| {
			layer.forgets.is_empty()
				&& layer.state.keys().all(&ignored)
				&& layer.entries.iter().all(|entry| ignored(&entry.key))
		})
	}

	pub fn len(&self) -> usize {
		self.layers().map(|layer| layer.state.len() + layer.entries.len()).sum()
	}

	pub fn rows_ordered(&self) -> RowsOrdered<'_> {
		RowsOrdered {
			entries: self.entries.iter(),
		}
	}

	pub fn state_sorted(&self) -> btree_map::Iter<'_, EncodedKey, PendingWrite> {
		self.state.iter()
	}

	pub fn iter_sorted(&self) -> PendingRange<'_> {
		self.range(..)
	}

	pub fn range<R>(&self, range: R) -> PendingRange<'_>
	where
		R: RangeBounds<EncodedKey>,
	{
		let block_start = [encode_u8(KeyTag::OperatorState as u8)];
		let block_end = [block_start[0] + 1];
		let start = range.start_bound().map(EncodedKey::as_slice);
		let end = range.end_bound().map(EncodedKey::as_slice);
		let below = self.row_segment(start, end_before(end, &block_start));
		let above = self.row_segment(start_from(start, &block_end), end);
		let state = self.state.range::<EncodedKey, _>((range.start_bound(), range.end_bound()));
		PendingRange {
			entries: &self.entries,
			below,
			state,
			above,
		}
	}

	pub fn collect_range<R>(&self, range: R, out: &mut BTreeMap<EncodedKey, PendingWrite>)
	where
		R: RangeBounds<EncodedKey>,
	{
		for (key, write) in self.below_range(&range).chain(self.range((range.start_bound(), range.end_bound())))
		{
			out.insert(key.clone(), write.clone());
		}
	}

	pub fn collect_range_back<R>(&self, range: R, limit: usize, out: &mut BTreeMap<EncodedKey, PendingWrite>)
	where
		R: RangeBounds<EncodedKey>,
	{
		let mut merged = BTreeMap::new();
		for (key, write) in self.below_range(&range).rev().take(limit) {
			merged.insert(key.clone(), write.clone());
		}
		for (key, write) in self.range((range.start_bound(), range.end_bound())).rev().take(limit) {
			merged.insert(key.clone(), write.clone());
		}
		out.extend(merged.into_iter().rev().take(limit));
	}

	fn row_segment(
		&self,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
	) -> Option<btree_map::Range<'_, EncodedKey, usize>> {
		holds_keys(start, end).then(|| self.index.range::<[u8], _>((start, end)))
	}
}

fn write_bytes(write: &PendingWrite) -> usize {
	match write {
		PendingWrite::Set(value) => value.len(),
		PendingWrite::Remove {
			..
		} => 0,
	}
}

fn is_state_key(key: &[u8]) -> bool {
	KeyTag::of(key) == Some(KeyTag::OperatorState)
}

fn end_before<'a>(end: Bound<&'a [u8]>, limit: &'a [u8]) -> Bound<&'a [u8]> {
	match end {
		Bound::Included(key) if key < limit => Bound::Included(key),
		Bound::Excluded(key) if key <= limit => Bound::Excluded(key),
		_ => Bound::Excluded(limit),
	}
}

fn start_from<'a>(start: Bound<&'a [u8]>, limit: &'a [u8]) -> Bound<&'a [u8]> {
	match start {
		Bound::Included(key) if key >= limit => Bound::Included(key),
		Bound::Excluded(key) if key >= limit => Bound::Excluded(key),
		_ => Bound::Included(limit),
	}
}

fn holds_keys(start: Bound<&[u8]>, end: Bound<&[u8]>) -> bool {
	match (start, end) {
		(Bound::Included(start), Bound::Included(end)) => start <= end,
		(Bound::Included(start) | Bound::Excluded(start), Bound::Included(end) | Bound::Excluded(end)) => {
			start < end
		}
		_ => true,
	}
}

#[cfg(test)]
pub mod tests;

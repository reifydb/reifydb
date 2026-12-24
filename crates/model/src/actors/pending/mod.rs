// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, btree_map},
	mem::{replace, take},
	ops::{Bound, RangeBounds},
	slice::Iter,
};

use reifydb_codec::{
	key::{encode_u8, encoded::EncodedKey},
	row::bytes::EncodedBytes,
};
use reifydb_value::value::{partition::Partition, row_number::RowNumber};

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

#[derive(Debug, Default, Clone)]
pub struct Pending {
	state: BTreeMap<EncodedKey, PendingWrite>,
	entries: Vec<(EncodedKey, PendingWrite)>,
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
			merged.put(layer.entries);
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
		self.pre.get(key).copied()
	}

	pub fn remember(&mut self, key: EncodedKey, row: Option<EncodedBytes>) {
		self.stored.entry(key).or_insert(row);
	}

	pub fn stored_at(&self, key: &EncodedKey) -> Option<Option<&EncodedBytes>> {
		self.stored.get(key).map(Option::as_ref)
	}

	pub fn put(&mut self, writes: Vec<(EncodedKey, PendingWrite)>) {
		for (key, write) in writes {
			self.bytes += key.len() + write_bytes(&write);
			if is_state_key(&key) {
				let key_bytes = key.len();
				if let Some(replaced) = self.state.insert(key, write) {
					self.bytes -= key_bytes + write_bytes(&replaced);
				}
				continue;
			}
			if let Some(&slot) = self.index.get(&key) {
				let replaced = replace(&mut self.entries[slot].1, write);
				self.bytes -= key.len() + write_bytes(&replaced);
				continue;
			}
			self.index.insert(key.clone(), self.entries.len());
			self.entries.push((key, write));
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
			self.index.get(key).map(|slot| &self.entries[*slot].1)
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
				&& layer.entries.iter().all(|(key, _)| ignored(key))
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

struct Layers<'pending> {
	below: Iter<'pending, Pending>,
	top: Option<&'pending Pending>,
}

impl<'pending> Iterator for Layers<'pending> {
	type Item = &'pending Pending;

	fn next(&mut self) -> Option<&'pending Pending> {
		self.below.next().or_else(|| self.top.take())
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let count = self.below.len().saturating_add(usize::from(self.top.is_some()));
		(count, Some(count))
	}
}

struct BelowWrites<'pending> {
	below: &'pending [Pending],
	keys: btree_map::Range<'pending, EncodedKey, usize>,
}

impl<'pending> Iterator for BelowWrites<'pending> {
	type Item = (&'pending EncodedKey, &'pending PendingWrite);

	fn next(&mut self) -> Option<(&'pending EncodedKey, &'pending PendingWrite)> {
		let below = self.below;
		self.keys.find_map(|(key, at)| below[*at].own_write_at(key).map(|write| (key, write)))
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let (_, upper) = self.keys.size_hint();
		(0, upper)
	}
}

impl DoubleEndedIterator for BelowWrites<'_> {
	fn next_back(&mut self) -> Option<Self::Item> {
		let below = self.below;
		self.keys.by_ref().rev().find_map(|(key, at)| below[*at].own_write_at(key).map(|write| (key, write)))
	}
}

pub struct RowsOrdered<'pending> {
	entries: Iter<'pending, (EncodedKey, PendingWrite)>,
}

impl<'pending> Iterator for RowsOrdered<'pending> {
	type Item = (&'pending EncodedKey, &'pending PendingWrite);

	fn next(&mut self) -> Option<(&'pending EncodedKey, &'pending PendingWrite)> {
		self.entries.next().map(|(key, write)| (key, write))
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.entries.size_hint()
	}
}

impl DoubleEndedIterator for RowsOrdered<'_> {
	fn next_back(&mut self) -> Option<Self::Item> {
		self.entries.next_back().map(|(key, write)| (key, write))
	}
}

pub struct PendingRange<'pending> {
	entries: &'pending [(EncodedKey, PendingWrite)],
	below: Option<btree_map::Range<'pending, EncodedKey, usize>>,
	state: btree_map::Range<'pending, EncodedKey, PendingWrite>,
	above: Option<btree_map::Range<'pending, EncodedKey, usize>>,
}

impl<'pending> Iterator for PendingRange<'pending> {
	type Item = (&'pending EncodedKey, &'pending PendingWrite);

	fn next(&mut self) -> Option<(&'pending EncodedKey, &'pending PendingWrite)> {
		let entries = self.entries;
		let row = |(key, slot): (&'pending EncodedKey, &'pending usize)| (key, &entries[*slot].1);
		self.below
			.as_mut()
			.and_then(Iterator::next)
			.map(row)
			.or_else(|| self.state.next())
			.or_else(|| self.above.as_mut().and_then(Iterator::next).map(row))
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let (below_lower, below_upper) = self.below.as_ref().map_or((0, Some(0)), Iterator::size_hint);
		let (state_lower, state_upper) = self.state.size_hint();
		let (above_lower, above_upper) = self.above.as_ref().map_or((0, Some(0)), Iterator::size_hint);
		let lower = below_lower.saturating_add(state_lower).saturating_add(above_lower);
		let upper = below_upper
			.zip(state_upper)
			.and_then(|(below, state)| below.checked_add(state))
			.zip(above_upper)
			.and_then(|(upper, above)| upper.checked_add(above));
		(lower, upper)
	}
}

impl<'pending> DoubleEndedIterator for PendingRange<'pending> {
	fn next_back(&mut self) -> Option<Self::Item> {
		let entries = self.entries;
		let row = |(key, slot): (&'pending EncodedKey, &'pending usize)| (key, &entries[*slot].1);
		self.above
			.as_mut()
			.and_then(DoubleEndedIterator::next_back)
			.map(row)
			.or_else(|| self.state.next_back())
			.or_else(|| self.below.as_mut().and_then(DoubleEndedIterator::next_back).map(row))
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

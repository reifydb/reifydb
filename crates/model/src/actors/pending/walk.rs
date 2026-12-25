// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::btree_map, slice::Iter};

use reifydb_codec::key::encoded::EncodedKey;

use super::{Pending, PendingWrite, RowEntry};

pub(crate) struct Layers<'pending> {
	pub(crate) below: Iter<'pending, Pending>,
	pub(crate) top: Option<&'pending Pending>,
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

pub(crate) struct BelowWrites<'pending> {
	pub(crate) below: &'pending [Pending],
	pub(crate) keys: btree_map::Range<'pending, EncodedKey, usize>,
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
	pub(crate) entries: Iter<'pending, RowEntry>,
}

impl<'pending> Iterator for RowsOrdered<'pending> {
	type Item = (&'pending EncodedKey, &'pending PendingWrite);

	fn next(&mut self) -> Option<(&'pending EncodedKey, &'pending PendingWrite)> {
		self.entries.next().map(|entry| (&entry.key, &entry.write))
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.entries.size_hint()
	}
}

impl DoubleEndedIterator for RowsOrdered<'_> {
	fn next_back(&mut self) -> Option<Self::Item> {
		self.entries.next_back().map(|entry| (&entry.key, &entry.write))
	}
}

pub struct PendingRange<'pending> {
	pub(crate) entries: &'pending [RowEntry],
	pub(crate) below: Option<btree_map::Range<'pending, EncodedKey, usize>>,
	pub(crate) state: btree_map::Range<'pending, EncodedKey, PendingWrite>,
	pub(crate) above: Option<btree_map::Range<'pending, EncodedKey, usize>>,
}

impl<'pending> Iterator for PendingRange<'pending> {
	type Item = (&'pending EncodedKey, &'pending PendingWrite);

	fn next(&mut self) -> Option<(&'pending EncodedKey, &'pending PendingWrite)> {
		let entries = self.entries;
		let row = |(key, slot): (&'pending EncodedKey, &'pending usize)| (key, &entries[*slot].write);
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
		let row = |(key, slot): (&'pending EncodedKey, &'pending usize)| (key, &entries[*slot].write);
		self.above
			.as_mut()
			.and_then(DoubleEndedIterator::next_back)
			.map(row)
			.or_else(|| self.state.next_back())
			.or_else(|| self.below.as_mut().and_then(DoubleEndedIterator::next_back).map(row))
	}
}

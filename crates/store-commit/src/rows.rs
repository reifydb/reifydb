// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::{Ordering, Reverse},
	collections::{BTreeMap, BinaryHeap, HashMap, HashSet, btree_map},
	mem,
	ops::RangeBounds,
	sync::Arc,
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{common::CommitVersion, metrics::heap::HeapSize};
use reifydb_value::reifydb_assertions;

use crate::entry::{Value, entry_bytes_with};

#[derive(Clone)]
pub(crate) enum Versions {
	One(CommitVersion, Value),
	Many(BTreeMap<Reverse<CommitVersion>, Value>),
}

impl Versions {
	fn insert(&mut self, version: CommitVersion, value: Value) -> Option<Value> {
		match self {
			Versions::One(held, current) if *held == version => Some(mem::replace(current, value)),
			Versions::One(held, current) => {
				let current = current.take();
				*self = Versions::Many(BTreeMap::from([
					(Reverse(*held), current),
					(Reverse(version), value),
				]));
				None
			}
			Versions::Many(versions) => versions.insert(Reverse(version), value),
		}
	}

	fn remove(&mut self, version: CommitVersion) -> Option<Value> {
		let removed = match self {
			Versions::One(held, value) if *held == version => {
				let value = value.take();
				*self = Versions::Many(BTreeMap::new());
				return Some(value);
			}
			Versions::One(..) => return None,
			Versions::Many(versions) => versions.remove(&Reverse(version)),
		};
		if let Versions::Many(versions) = self
			&& versions.len() == 1
		{
			let (Reverse(held), value) = versions.pop_first().expect("one version is left");
			*self = Versions::One(held, value);
		}
		removed
	}

	fn is_empty(&self) -> bool {
		matches!(self, Versions::Many(versions) if versions.is_empty())
	}

	fn visible(&self, version: CommitVersion) -> Option<(CommitVersion, &Value)> {
		match self {
			Versions::One(held, value) => (*held <= version).then_some((*held, value)),
			Versions::Many(versions) => {
				versions.range(Reverse(version)..).next().map(|(Reverse(found), value)| (*found, value))
			}
		}
	}

	pub fn iter(&self) -> VersionValues<'_> {
		match self {
			Versions::One(held, value) => VersionValues {
				one: Some((*held, value)),
				many: None,
			},
			Versions::Many(versions) => VersionValues {
				one: None,
				many: Some(versions.iter()),
			},
		}
	}
}

pub(crate) struct VersionValues<'rows> {
	one: Option<(CommitVersion, &'rows Value)>,
	many: Option<btree_map::Iter<'rows, Reverse<CommitVersion>, Value>>,
}

impl<'rows> Iterator for VersionValues<'rows> {
	type Item = (CommitVersion, &'rows Value);

	fn next(&mut self) -> Option<(CommitVersion, &'rows Value)> {
		self.one.take().or_else(|| {
			self.many.as_mut().and_then(Iterator::next).map(|(Reverse(version), value)| (*version, value))
		})
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let count = self
			.many
			.as_ref()
			.map_or(0, ExactSizeIterator::len)
			.saturating_add(usize::from(self.one.is_some()));
		(count, Some(count))
	}
}

#[derive(Clone, Default)]
pub(crate) struct RowMap {
	entries: BTreeMap<EncodedKey, Versions>,
	bytes: u64,
	len: u64,
	versions: BTreeMap<CommitVersion, u32>,
}

impl RowMap {
	pub fn insert(&mut self, key: EncodedKey, version: CommitVersion, value: Value) {
		let key_heap = key.heap_size();
		let bytes = entry_bytes_with(key_heap, &value);

		let replaced = match self.entries.entry(key) {
			btree_map::Entry::Vacant(slot) => {
				slot.insert(Versions::One(version, value));
				None
			}
			btree_map::Entry::Occupied(mut slot) => slot.get_mut().insert(version, value),
		};
		match replaced {
			Some(replaced) => self.bytes = self.bytes.saturating_sub(entry_bytes_with(key_heap, &replaced)),
			None => {
				*self.versions.entry(version).or_insert(0) += 1;
				self.len += 1;
			}
		}
		self.bytes = self.bytes.saturating_add(bytes);
	}

	pub fn remove(&mut self, dropped: &HashMap<EncodedKey, HashSet<CommitVersion>>) -> Vec<Removed> {
		let mut removed = Vec::new();
		for (key, versions) in dropped {
			let Some(held) = self.entries.get_mut(key) else {
				continue;
			};
			let key_heap = key.heap_size();
			for version in versions {
				let Some(value) = held.remove(*version) else {
					continue;
				};
				self.bytes = self.bytes.saturating_sub(entry_bytes_with(key_heap, &value));
				Self::release(&mut self.versions, *version);
				self.len -= 1;
				removed.push(Removed {
					key: key.clone(),
					version: *version,
					value,
				});
			}
			if held.is_empty() {
				self.entries.remove(key);
			}
		}
		removed
	}

	fn release(versions: &mut BTreeMap<CommitVersion, u32>, version: CommitVersion) {
		let count = versions.get_mut(&version).expect("every stored version is counted");
		*count -= 1;
		if *count == 0 {
			versions.remove(&version);
		}
	}

	pub fn get(&self, key: &[u8], version: CommitVersion) -> Option<(CommitVersion, &Value)> {
		self.entries.get(key).and_then(|versions| versions.visible(version))
	}

	pub fn versions_for(&self, key: &[u8]) -> Option<&Versions> {
		self.entries.get(key)
	}

	pub fn range<R>(&self, bounds: R) -> btree_map::Range<'_, EncodedKey, Versions>
	where
		R: RangeBounds<[u8]>,
	{
		self.entries.range::<[u8], R>(bounds)
	}

	pub fn bytes(&self) -> u64 {
		self.bytes
	}

	pub fn len(&self) -> u64 {
		self.len
	}

	pub fn is_empty(&self) -> bool {
		self.entries.is_empty()
	}

	pub fn version_min(&self) -> Option<CommitVersion> {
		self.versions.keys().next().copied()
	}

	pub fn version_max(&self) -> Option<CommitVersion> {
		self.versions.keys().next_back().copied()
	}

	pub fn merged(maps: &[&RowMap]) -> Self {
		let mut groups = MergedRows::new(maps.iter().map(|rows| rows.entries.iter()).collect(), false);
		let mut entries: Vec<(EncodedKey, Versions)> = Vec::new();
		while let Some((key, group)) = groups.next_group() {
			let mut joined: Option<Versions> = None;
			for (version, value) in group.iter().copied().flat_map(Versions::iter) {
				match &mut joined {
					None => joined = Some(Versions::One(version, value.clone())),
					Some(held) => {
						held.insert(version, value.clone());
					}
				}
			}
			entries.push((key.clone(), joined.expect("a merged key holds at least one version")));
		}
		let mut versions: BTreeMap<CommitVersion, u32> = BTreeMap::new();
		for rows in maps {
			for (version, count) in &rows.versions {
				*versions.entry(*version).or_insert(0) += count;
			}
		}
		Self {
			entries: entries.into_iter().collect(),
			bytes: maps.iter().map(|rows| rows.bytes).sum(),
			len: maps.iter().map(|rows| rows.len).sum(),
			versions,
		}
	}
}

pub(crate) struct Removed {
	pub key: EncodedKey,
	pub version: CommitVersion,
	pub value: Value,
}

pub(crate) fn lookup<'a>(
	maps: impl Iterator<Item = &'a RowMap>,
	key: &[u8],
	version: CommitVersion,
) -> Option<(CommitVersion, &'a Value)> {
	let mut best: Option<(CommitVersion, &'a Value)> = None;
	for rows in maps {
		if rows.version_min().is_none_or(|min| min > version) {
			continue;
		}
		if let Some((found, _)) = best
			&& rows.version_max().is_some_and(|max| max <= found)
		{
			continue;
		}
		if let Some((found, value)) = rows.get(key, version)
			&& best.is_none_or(|(best, _)| found > best)
		{
			best = Some((found, value));
		}
	}
	best
}

struct Head<'a> {
	key: &'a EncodedKey,
	versions: &'a Versions,
	source: usize,
	reverse: bool,
}

impl PartialEq for Head<'_> {
	fn eq(&self, other: &Self) -> bool {
		self.key == other.key
	}
}

impl Eq for Head<'_> {}

impl PartialOrd for Head<'_> {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for Head<'_> {
	fn cmp(&self, other: &Self) -> Ordering {
		let order = self.key.cmp(other.key);
		if self.reverse {
			order
		} else {
			order.reverse()
		}
	}
}

pub(crate) struct MergedRows<'a, I>
where
	I: Iterator<Item = (&'a EncodedKey, &'a Versions)>,
{
	iters: Vec<I>,
	heads: BinaryHeap<Head<'a>>,
	reverse: bool,
	group: Vec<&'a Versions>,
}

impl<'a, I> MergedRows<'a, I>
where
	I: Iterator<Item = (&'a EncodedKey, &'a Versions)>,
{
	pub fn new(mut iters: Vec<I>, reverse: bool) -> Self {
		let mut heads = BinaryHeap::with_capacity(iters.len());
		for (source, iter) in iters.iter_mut().enumerate() {
			if let Some((key, versions)) = iter.next() {
				heads.push(Head {
					key,
					versions,
					source,
					reverse,
				});
			}
		}
		Self {
			iters,
			heads,
			reverse,
			group: Vec::new(),
		}
	}

	fn advance(&mut self, source: usize) {
		if let Some((key, versions)) = self.iters[source].next() {
			self.heads.push(Head {
				key,
				versions,
				source,
				reverse: self.reverse,
			});
		}
	}

	pub fn next_group(&mut self) -> Option<(&'a EncodedKey, &[&'a Versions])> {
		let first = self.heads.pop()?;
		let target = first.key;
		self.group.clear();
		self.group.push(first.versions);
		self.advance(first.source);
		while self.heads.peek().is_some_and(|head| head.key == target) {
			let head = self.heads.pop().expect("a peeked heap yields");
			self.group.push(head.versions);
			self.advance(head.source);
		}
		Some((target, &self.group))
	}
}

#[derive(Default)]
pub(crate) struct ActiveRows {
	rows: RowMap,
}

impl ActiveRows {
	pub fn rows(&self) -> &RowMap {
		&self.rows
	}

	pub fn insert(&mut self, key: EncodedKey, version: CommitVersion, value: Value) {
		self.rows.insert(key, version, value);
	}

	pub fn version_min(&self) -> Option<CommitVersion> {
		self.rows.version_min()
	}

	pub fn compact(&mut self, dropped: &HashMap<EncodedKey, HashSet<CommitVersion>>) -> Vec<Removed> {
		self.rows.remove(dropped)
	}

	pub fn bytes(&self) -> u64 {
		self.rows.bytes()
	}

	pub fn is_empty(&self) -> bool {
		self.rows.is_empty()
	}

	pub fn close(self) -> ClosedRows {
		reifydb_assertions! {
			assert!(
				!self.rows.is_empty(),
				"closing an empty active map mints a closed map with no version range, and the flush \
				 orders closed maps by that range"
			);
		}
		ClosedRows {
			rows: self.rows,
		}
	}
}

#[derive(Clone)]
pub(crate) struct ClosedRows {
	rows: RowMap,
}

impl ClosedRows {
	pub fn rows(&self) -> &RowMap {
		&self.rows
	}

	pub fn version_min(&self) -> CommitVersion {
		self.rows.version_min().expect("a closed map holds at least one row")
	}

	pub fn without(&self, dropped: &HashMap<EncodedKey, HashSet<CommitVersion>>) -> (Option<Self>, Vec<Removed>) {
		let mut rows = self.rows.clone();
		let removed = rows.remove(dropped);
		let kept = (!rows.is_empty()).then_some(Self {
			rows,
		});
		(kept, removed)
	}

	pub fn merged(inputs: &[Arc<ClosedRows>]) -> Self {
		let maps: Vec<&RowMap> = inputs.iter().map(|map| map.rows()).collect();
		Self {
			rows: RowMap::merged(&maps),
		}
	}
}

pub(crate) fn tier(bytes: u64, fan_in: usize) -> u32 {
	bytes.max(1).ilog(fan_in as u64)
}

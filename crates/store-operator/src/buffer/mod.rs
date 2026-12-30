// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod seen;

use std::{
	cmp::Ordering as KeyOrder,
	collections::{BTreeMap, BTreeSet},
	iter::Peekable,
	mem,
	ops::Bound,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use dashmap::DashMap;
use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::KEYSPACES,
		state::{GroupStateKey, group::GroupId},
	},
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_store_api::operator::types::{BufferedState, OperatorWrite, Scan, StagedWrite};
use reifydb_value::byte_size::ByteSize;
use seen::{Seen, seen_hash};

use crate::cache::in_forgotten;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Pending {
	Fresh(EncodedPodRow),
	Set(EncodedPodRow),
	Remove,
}

impl Pending {
	fn row(&self) -> Option<&EncodedPodRow> {
		match self {
			Pending::Fresh(row) | Pending::Set(row) => Some(row),
			Pending::Remove => None,
		}
	}

	fn state(&self) -> BufferedState {
		match self.row() {
			Some(row) => BufferedState::Row(row.clone()),
			None => BufferedState::Tombstone,
		}
	}

	fn staged(&self) -> StagedWrite {
		match self.row() {
			Some(row) => StagedWrite::Set(row.clone()),
			None => StagedWrite::Remove,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Removal {
	Tombstone,
	Erase,
}

pub(crate) type Rows = BTreeMap<EncodedKey, Pending>;

#[derive(Default)]
struct FrozenRows {
	rows: Arc<Rows>,
	seen: Seen,
	bytes: u64,
}

impl FrozenRows {
	fn is_empty(&self) -> bool {
		self.rows.is_empty()
	}
}

#[derive(Default)]
pub(crate) struct OperatorBuffer {
	active: Rows,
	active_seen: Seen,
	active_bytes: u64,
	frozen: FrozenRows,
	bytes: ByteSize,
}

#[derive(Clone, Copy, Default)]
struct Delta {
	added_bytes: u64,
	removed_bytes: u64,
	added_entries: u64,
	removed_entries: u64,
}

impl Delta {
	fn add(&mut self, key: &EncodedKey, pending: &Pending) {
		self.added_bytes += entry_bytes(key, pending);
		self.added_entries += 1;
	}

	fn remove(&mut self, key: &EncodedKey, pending: &Pending) {
		self.removed_bytes += entry_bytes(key, pending);
		self.removed_entries += 1;
	}
}

fn entry_bytes(key: &EncodedKey, pending: &Pending) -> u64 {
	(key.len() + pending.row().map_or(0, |row| row.len())) as u64
}

fn map_bytes(map: &BTreeMap<EncodedKey, Pending>) -> u64 {
	map.iter().map(|(key, pending)| entry_bytes(key, pending)).sum()
}

impl OperatorBuffer {
	fn get(&self, key: &EncodedKey) -> Option<&Pending> {
		let hash = seen_hash(key);
		let active = match self.active_seen.contains(&hash) {
			true => self.active.get(key),
			false => None,
		};
		active.or_else(|| match self.frozen.seen.contains(&hash) {
			true => self.frozen.rows.get(key),
			false => None,
		})
	}

	fn write(&mut self, write: &OperatorWrite, removal: Removal, delta: &mut Delta) {
		let (key, next) = match write {
			OperatorWrite::Insert {
				key,
				post,
				..
			} => {
				let next = match (removal, self.active.get(key.as_encoded())) {
					(Removal::Tombstone, Some(Pending::Remove | Pending::Set(_))) => {
						Pending::Set(post.clone())
					}
					_ => Pending::Fresh(post.clone()),
				};
				(key.as_encoded(), Some(next))
			}
			OperatorWrite::Replace {
				key,
				post,
				..
			} => {
				let next = match (removal, self.active.get(key.as_encoded())) {
					(Removal::Erase, _) | (Removal::Tombstone, Some(Pending::Fresh(_))) => {
						Pending::Fresh(post.clone())
					}
					_ => Pending::Set(post.clone()),
				};
				(key.as_encoded(), Some(next))
			}
			OperatorWrite::Remove {
				key,
				..
			} => {
				let next = match (removal, self.active.get(key.as_encoded())) {
					(Removal::Erase, _) | (Removal::Tombstone, Some(Pending::Fresh(_))) => None,
					(Removal::Tombstone, _) => Some(Pending::Remove),
				};
				(key.as_encoded(), next)
			}
		};
		let previous = match next {
			Some(next) => {
				delta.add(key, &next);
				self.active_seen.insert(seen_hash(key));
				self.active.insert(key.clone(), next)
			}
			None => self.active.remove(key),
		};
		if let Some(previous) = previous {
			delta.remove(key, &previous);
		}
	}

	fn page(
		&self,
		ranges: &[EncodedKeyRange],
		after: Option<&EncodedKey>,
		limit: usize,
		scan: Scan,
	) -> Vec<(GroupStateKey, Option<EncodedPodRow>)> {
		let frozen = self.frozen.rows.as_ref();
		let mut items: Vec<(GroupStateKey, Option<EncodedPodRow>)> = Vec::new();
		for range in ranges {
			if items.len() >= limit {
				break;
			}
			let cursor = items.last().map(|(key, _)| key.as_encoded().clone()).or_else(|| after.cloned());
			let (start, end) = clamped(range, cursor.as_ref(), scan);
			if is_empty_range(start, end) {
				continue;
			}
			let mut push = |key: &EncodedKey, pending: &Pending| {
				items.push((GroupStateKey::bound_unchecked(key.clone()), pending.row().cloned()));
				items.len() >= limit
			};
			let range = (start, end);
			match scan {
				Scan::Forward => merge(
					self.active.range::<EncodedKey, _>(range).peekable(),
					frozen.range::<EncodedKey, _>(range).peekable(),
					KeyOrder::Less,
					&mut push,
				),
				Scan::Backward => merge(
					self.active.range::<EncodedKey, _>(range).rev().peekable(),
					frozen.range::<EncodedKey, _>(range).rev().peekable(),
					KeyOrder::Greater,
					&mut push,
				),
			}
		}
		items
	}
}

fn clamped<'a>(
	range: &'a EncodedKeyRange,
	cursor: Option<&'a EncodedKey>,
	scan: Scan,
) -> (Bound<&'a EncodedKey>, Bound<&'a EncodedKey>) {
	let (start, end) = (range.start.as_ref(), range.end.as_ref());
	let Some(cursor) = cursor else {
		return (start, end);
	};
	match (scan, start, end) {
		(Scan::Forward, Bound::Included(key) | Bound::Excluded(key), _) if key > cursor => (start, end),
		(Scan::Forward, _, _) => (Bound::Excluded(cursor), end),
		(Scan::Backward, _, Bound::Included(key) | Bound::Excluded(key)) if key < cursor => (start, end),
		(Scan::Backward, _, _) => (start, Bound::Excluded(cursor)),
	}
}

fn merge<'a, I: Iterator<Item = (&'a EncodedKey, &'a Pending)>>(
	mut active: Peekable<I>,
	mut frozen: Peekable<I>,
	first: KeyOrder,
	push: &mut impl FnMut(&EncodedKey, &Pending) -> bool,
) {
	loop {
		let (key, pending) = match (active.peek(), frozen.peek()) {
			(None, None) => return,
			(Some(_), None) => active.next().expect("peeked"),
			(None, Some(_)) => frozen.next().expect("peeked"),
			(Some((left, _)), Some((right, _))) => {
				let order = left.cmp(right);
				if order == KeyOrder::Equal {
					frozen.next();
					active.next().expect("peeked")
				} else if order == first {
					active.next().expect("peeked")
				} else {
					frozen.next().expect("peeked")
				}
			}
		};
		if push(key, pending) {
			return;
		}
	}
}

#[derive(Default)]
pub(crate) struct WriteBuffer {
	operators: DashMap<OperatorId, Arc<Mutex<OperatorBuffer>>>,
	dirty_bytes: AtomicU64,
	dirty_entries: AtomicU64,
}

pub(crate) struct Frozen {
	pub(crate) maps: Vec<(OperatorId, Arc<Rows>)>,
	pub(crate) bytes: ByteSize,
}

impl Frozen {
	pub(crate) fn operators(&self) -> Vec<OperatorId> {
		self.maps.iter().map(|(operator, _)| *operator).collect()
	}

	pub(crate) fn writes(
		&self,
		forgotten: &BTreeSet<(OperatorId, GroupId)>,
	) -> Vec<(OperatorId, GroupStateKey, StagedWrite)> {
		let mut writes = Vec::with_capacity(self.maps.iter().map(|(_, rows)| rows.len()).sum());
		for (operator, rows) in &self.maps {
			writes.extend(rows.iter().filter(|(key, _)| !in_forgotten(forgotten, *operator, key)).map(
				|(key, pending)| {
					(*operator, GroupStateKey::bound_unchecked(key.clone()), pending.staged())
				},
			));
		}
		writes
	}
}

impl WriteBuffer {
	fn operator(&self, operator: OperatorId) -> Option<Arc<Mutex<OperatorBuffer>>> {
		self.operators.get(&operator).map(|buffer| Arc::clone(buffer.value()))
	}

	fn operator_or_create(&self, operator: OperatorId) -> Arc<Mutex<OperatorBuffer>> {
		if let Some(buffer) = self.operator(operator) {
			return buffer;
		}
		Arc::clone(self.operators.entry(operator).or_default().value())
	}

	fn settle_delta(&self, delta: Delta) {
		self.dirty_bytes.fetch_add(delta.added_bytes, Ordering::Relaxed);
		self.dirty_bytes.fetch_sub(delta.removed_bytes, Ordering::Relaxed);
		self.dirty_entries.fetch_add(delta.added_entries, Ordering::Relaxed);
		self.dirty_entries.fetch_sub(delta.removed_entries, Ordering::Relaxed);
	}

	pub(crate) fn record(&self, writes: &[OperatorWrite], removal: Removal) {
		let mut grouped: BTreeMap<OperatorId, Vec<&OperatorWrite>> = BTreeMap::new();
		for write in writes {
			if !matches!(write, OperatorWrite::Remove { .. })
				&& !write.key().keyspace().is_some_and(|id| KEYSPACES.iter().any(|spec| spec.id == id))
			{
				panic!("a write must name a keyspace the catalogue declares");
			}
			grouped.entry(write.operator()).or_default().push(write);
		}
		for (operator, group) in grouped {
			let buffer = self.operator_or_create(operator);
			let mut inner = buffer.lock();
			let mut delta = Delta::default();
			for write in group {
				inner.write(write, removal, &mut delta);
			}
			inner.bytes =
				ByteSize::from_bytes(inner.bytes.as_bytes() + delta.added_bytes - delta.removed_bytes);
			inner.active_bytes = inner.active_bytes + delta.added_bytes - delta.removed_bytes;
			self.settle_delta(delta);
		}
	}

	pub(crate) fn lookup(&self, operator: OperatorId, keys: &[&EncodedKey]) -> Vec<BufferedState> {
		let Some(buffer) = self.operator(operator) else {
			return vec![BufferedState::Absent; keys.len()];
		};
		let inner = buffer.lock();
		keys.iter().map(|key| inner.get(key).map_or(BufferedState::Absent, Pending::state)).collect()
	}

	pub(crate) fn page(
		&self,
		operator: OperatorId,
		ranges: &[EncodedKeyRange],
		after: Option<&EncodedKey>,
		limit: usize,
		scan: Scan,
	) -> Vec<(GroupStateKey, Option<EncodedPodRow>)> {
		if limit == 0 || ranges.is_empty() {
			return Vec::new();
		}
		let Some(buffer) = self.operator(operator) else {
			return Vec::new();
		};
		let inner = buffer.lock();
		inner.page(ranges, after, limit, scan)
	}

	pub(crate) fn freeze(&self) -> Frozen {
		let mut maps = Vec::new();
		let mut bytes = 0u64;
		for operator in self.operators() {
			let Some(buffer) = self.operator(operator) else {
				continue;
			};
			let mut inner = buffer.lock();
			if inner.active.is_empty() {
				inner.active_seen.clear();
				continue;
			}
			assert!(
				inner.frozen.is_empty(),
				"operator {} froze its buffer while the previous flush of it never settled",
				operator.0
			);
			let rows = Arc::new(mem::take(&mut inner.active));
			let frozen_bytes = mem::take(&mut inner.active_bytes);
			self.dirty_bytes.fetch_sub(frozen_bytes, Ordering::Relaxed);
			self.dirty_entries.fetch_sub(rows.len() as u64, Ordering::Relaxed);
			bytes += frozen_bytes;
			inner.frozen = FrozenRows {
				rows: Arc::clone(&rows),
				seen: mem::take(&mut inner.active_seen),
				bytes: frozen_bytes,
			};
			maps.push((operator, rows));
		}
		Frozen {
			maps,
			bytes: ByteSize::from_bytes(bytes),
		}
	}

	pub(crate) fn settle(&self, operators: &[OperatorId]) -> Vec<Arc<Rows>> {
		let mut released = Vec::with_capacity(operators.len());
		for operator in operators {
			let Some(buffer) = self.operator(*operator) else {
				continue;
			};
			let mut inner = buffer.lock();
			let frozen = mem::take(&mut inner.frozen);
			if !frozen.is_empty() {
				inner.bytes = inner.bytes.saturating_sub(ByteSize::from_bytes(frozen.bytes));
				released.push(frozen.rows);
			}
		}
		released
	}

	pub(crate) fn drop_operator(&self, operator: OperatorId) {
		let Some((_, buffer)) = self.operators.remove(&operator) else {
			return;
		};
		let inner = buffer.lock();
		self.dirty_bytes.fetch_sub(map_bytes(&inner.active), Ordering::Relaxed);
		self.dirty_entries.fetch_sub(inner.active.len() as u64, Ordering::Relaxed);
	}

	pub(crate) fn operators(&self) -> Vec<OperatorId> {
		let mut operators: Vec<OperatorId> = self.operators.iter().map(|entry| *entry.key()).collect();
		operators.sort_unstable();
		operators
	}

	pub(crate) fn dirty(&self) -> (ByteSize, u64) {
		(
			ByteSize::from_bytes(self.dirty_bytes.load(Ordering::Relaxed)),
			self.dirty_entries.load(Ordering::Relaxed),
		)
	}

	pub(crate) fn bytes(&self) -> ByteSize {
		let mut total = ByteSize::ZERO;
		for operator in self.operators() {
			if let Some(buffer) = self.operator(operator) {
				total = total.saturating_add(buffer.lock().bytes);
			}
		}
		total
	}

	#[cfg(reifydb_assertions)]
	pub(crate) fn walked_dirty(&self) -> (ByteSize, u64) {
		let mut bytes = 0u64;
		let mut entries = 0u64;
		for operator in self.operators() {
			if let Some(buffer) = self.operator(operator) {
				let inner = buffer.lock();
				bytes += map_bytes(&inner.active);
				entries += inner.active.len() as u64;
			}
		}
		(ByteSize::from_bytes(bytes), entries)
	}
}

fn is_empty_range(start: Bound<&EncodedKey>, end: Bound<&EncodedKey>) -> bool {
	let (Bound::Included(low) | Bound::Excluded(low)) = start else {
		return false;
	};
	let (Bound::Included(high) | Bound::Excluded(high)) = end else {
		return false;
	};
	match low.cmp(high) {
		KeyOrder::Greater => true,
		KeyOrder::Equal => matches!(start, Bound::Excluded(_)) || matches!(end, Bound::Excluded(_)),
		KeyOrder::Less => false,
	}
}

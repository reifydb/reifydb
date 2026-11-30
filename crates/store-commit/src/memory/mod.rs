// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::Reverse,
	collections::{BTreeMap, HashMap, HashSet, VecDeque},
	iter, mem,
	ops::{Bound, ControlFlow, Range},
	sync::Arc,
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{common::CommitVersion, metrics::heap::HeapSize};
use reifydb_runtime::sync::{
	mutex::Mutex,
	rwlock::{RwLock, RwLockWriteGuard},
};
use reifydb_value::{byte_size::ByteSize, reifydb_assertions, util::cowvec::CowVec};
use tracing::instrument;

use crate::{
	entry::{Value, entry_bytes, entry_bytes_with, value_bytes_of},
	rows::{ActiveRows, ClosedRows, MergedRows, Removed, RowMap, Versions, lookup, tier},
	storage::{Read, Remove, RowStats, RowTallies, Rows, Write},
	store::EvictedVersion,
};

#[derive(Default)]
pub struct MemoryRows {
	active: RwLock<ActiveRows>,
	closed: RwLock<VecDeque<Arc<ClosedRows>>>,
	counts: Mutex<Counts>,
	merging: Mutex<()>,
}

#[derive(Default)]
struct Counts {
	keys: u64,
	current_bytes: u64,
	historical_bytes: u64,
}

impl MemoryRows {
	#[instrument(name = "store::commit::active_write", level = "debug", skip_all)]
	fn active_write(&self) -> RwLockWriteGuard<'_, ActiveRows> {
		self.active.write()
	}

	fn merge_run(&self, fan_in: usize, cap: ByteSize, close_threshold: ByteSize) -> bool {
		let snapshot: Vec<Arc<ClosedRows>> = self.closed.read().iter().cloned().collect();
		let Some(run) = mergeable_run(&snapshot, fan_in, cap.as_bytes(), close_threshold.as_bytes()) else {
			return false;
		};
		let inputs = &snapshot[run];
		let merged = Arc::new(ClosedRows::merged(inputs));
		let mut closed = self.closed.write();
		let start = closed
			.iter()
			.position(|map| Arc::ptr_eq(map, &inputs[0]))
			.expect("only remove drops closed maps, and it waits on the merge lock");
		reifydb_assertions! {
			assert!(
				inputs.iter().enumerate().all(|(offset, input)| closed
					.get(start + offset)
					.is_some_and(|held| Arc::ptr_eq(held, input))),
				"the merge inputs must still be neighbours in the closed maps when the merged map replaces them"
			);
		}
		closed.drain(start..start + inputs.len());
		closed.insert(start, merged);
		true
	}
}

impl Rows for MemoryRows {
	fn empty(&self) -> Self {
		Self::default()
	}
}

impl Read for MemoryRows {
	fn get(&self, key: &[u8], version: CommitVersion) -> Option<(CommitVersion, Option<CowVec<u8>>)> {
		let active = self.active.read();
		let closed = self.closed.read();
		lookup(iter::once(active.rows()).chain(closed.iter().rev().map(|map| map.rows())), key, version)
			.map(|(found, value)| (found, value.clone()))
	}

	fn scan(
		&self,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		reverse: bool,
		visit: impl FnMut(&EncodedKey, &[(CommitVersion, &Option<CowVec<u8>>)]) -> ControlFlow<()>,
	) {
		let active = self.active.read();
		let closed = self.closed.read();
		walk(
			iter::once(active.rows()).chain(closed.iter().rev().map(|map| map.rows())),
			start,
			end,
			reverse,
			visit,
		);
	}

	fn scan_closed(
		&self,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		cutoff: CommitVersion,
		visit: impl FnMut(&EncodedKey, &[(CommitVersion, &Option<CowVec<u8>>)]) -> ControlFlow<()>,
	) {
		let closed: Vec<Arc<ClosedRows>> =
			self.closed.read().iter().rev().filter(|map| map.min_version() <= cutoff).cloned().collect();
		walk(closed.iter().map(|map| map.rows()), start, end, false, visit);
	}

	fn versions_batch(&self, keys: &[EncodedKey]) -> Vec<Vec<CommitVersion>> {
		let mut order: Vec<usize> = (0..keys.len()).collect();
		order.sort_unstable_by(|a, b| keys[*a].cmp(&keys[*b]));
		let mut out: Vec<Vec<CommitVersion>> = vec![Vec::new(); keys.len()];
		let (Some(first), Some(last)) = (order.first(), order.last()) else {
			return out;
		};
		let bounds: (Bound<&[u8]>, Bound<&[u8]>) =
			(Bound::Included(keys[*first].as_ref()), Bound::Included(keys[*last].as_ref()));
		let snapshot: Vec<Arc<ClosedRows>> = {
			let active = self.active.read();
			let snapshot = self.closed.read().iter().cloned().collect();
			collect_versions(active.rows(), keys, &order, bounds, &mut out);
			snapshot
		};
		for map in &snapshot {
			collect_versions(map.rows(), keys, &order, bounds, &mut out);
		}
		drop(snapshot);
		for versions in &mut out {
			versions.sort_unstable();
			versions.dedup();
		}
		out
	}

	fn stats(&self) -> RowStats {
		let active = self.active.read();
		let closed = self.closed.read();
		let maps = || iter::once(active.rows()).chain(closed.iter().map(|map| map.rows()));
		RowStats {
			oldest: maps().filter_map(RowMap::min_version).min(),
			active_oldest: active.min_version(),
			closed_maps: closed.len() as u64,
		}
	}

	fn tallies(&self) -> RowTallies {
		let counts = self.counts.lock();
		RowTallies {
			current_bytes: ByteSize::from_bytes(counts.current_bytes),
			historical_bytes: ByteSize::from_bytes(counts.historical_bytes),
			keys: counts.keys,
		}
	}
}

impl Write for MemoryRows {
	fn insert(&self, version: CommitVersion, rows: Vec<(EncodedKey, Option<CowVec<u8>>)>) -> ByteSize {
		let mut active = self.active_write();
		let closed = self.closed.read();
		let mut counts = self.counts.lock();
		for (key, value) in rows {
			let key_heap = key.heap_size();
			let bytes = entry_bytes_with(key_heap, &value);
			let newest = lookup(
				iter::once(active.rows()).chain(closed.iter().rev().map(|map| map.rows())),
				&key,
				CommitVersion(u64::MAX),
			)
			.map(|(found, held)| (found, entry_bytes_with(key_heap, held)));
			let replaced = active
				.rows()
				.versions_for(&key)
				.and_then(|found| found.exact(version))
				.map_or(0, |held| entry_bytes_with(key_heap, held));
			active.insert(key, version, value);
			match newest {
				None => {
					counts.keys = counts.keys.saturating_add(1);
					counts.current_bytes = counts.current_bytes.saturating_add(bytes);
				}
				Some((found, newest_bytes)) if version >= found => {
					counts.current_bytes =
						counts.current_bytes.saturating_add(bytes).saturating_sub(newest_bytes);
					counts.historical_bytes = counts
						.historical_bytes
						.saturating_add(newest_bytes)
						.saturating_sub(replaced);
				}
				Some(_) => {
					counts.historical_bytes =
						counts.historical_bytes.saturating_add(bytes).saturating_sub(replaced);
				}
			}
		}
		ByteSize::from_bytes(active.bytes())
	}

	fn close(&self) {
		let mut active = self.active_write();
		if active.is_empty() {
			return;
		}
		let closing = mem::take(&mut *active);
		self.closed.write().push_back(Arc::new(closing.close()));
	}

	fn merge(&self, fan_in: usize, cap: ByteSize, close_threshold: ByteSize, backlog: usize) {
		if backlog == 0 {
			let _merging = self.merging.lock();
			while self.merge_run(fan_in, cap, close_threshold) {}
			return;
		}
		let cap_tier = tier(cap.as_bytes(), fan_in);
		let mergeable =
			self.closed.read().iter().filter(|map| tier(map.rows().bytes(), fan_in) < cap_tier).count();
		if mergeable <= backlog {
			return;
		}
		let Some(_merging) = self.merging.try_lock() else {
			return;
		};
		self.merge_run(fan_in, cap, close_threshold);
	}
}

const REMOVE_CHUNK: usize = 4096;

const SEEK_AFTER: usize = 16;

fn collect_versions(
	rows: &RowMap,
	keys: &[EncodedKey],
	order: &[usize],
	bounds: (Bound<&[u8]>, Bound<&[u8]>),
	out: &mut [Vec<CommitVersion>],
) {
	let mut range = rows.range(bounds).peekable();
	for &index in order {
		let key: &[u8] = keys[index].as_ref();
		let mut steps = 0;
		while range.peek().is_some_and(|(held, _)| AsRef::<[u8]>::as_ref(*held) < key) {
			if steps == SEEK_AFTER {
				range = rows.range((Bound::Included(key), bounds.1)).peekable();
				break;
			}
			range.next();
			steps += 1;
		}
		if let Some((held, found)) = range.peek()
			&& AsRef::<[u8]>::as_ref(*held) == key
		{
			out[index].extend(found.iter().map(|(version, _)| version));
		}
	}
}

fn chunks_by_key(pairs: Vec<(EncodedKey, CommitVersion)>, limit: usize) -> Vec<Vec<(EncodedKey, CommitVersion)>> {
	let mut by_key: BTreeMap<EncodedKey, Vec<CommitVersion>> = BTreeMap::new();
	for (key, version) in pairs {
		by_key.entry(key).or_default().push(version);
	}
	let mut chunks = Vec::new();
	let mut chunk = Vec::new();
	for (key, versions) in by_key {
		if !chunk.is_empty() && chunk.len() + versions.len() > limit {
			chunks.push(mem::take(&mut chunk));
		}
		chunk.extend(versions.into_iter().map(|version| (key.clone(), version)));
	}
	if !chunk.is_empty() {
		chunks.push(chunk);
	}
	chunks
}

fn mergeable_run(maps: &[Arc<ClosedRows>], fan_in: usize, cap: u64, close_threshold: u64) -> Option<Range<usize>> {
	let cap_tier = tier(cap, fan_in);
	let close_tier = tier(close_threshold, fan_in);
	let tiers: Vec<u32> = maps.iter().map(|map| tier(map.rows().bytes(), fan_in)).collect();
	let bytes = |run: &Range<usize>| -> u64 { maps[run.clone()].iter().map(|map| map.rows().bytes()).sum() };
	let runs = || (fan_in..=maps.len()).map(|end| end - fan_in..end);
	runs().find(|run| {
		tiers[run.clone()].iter().all(|tier| *tier == tiers[run.start]) && tier(bytes(run), fan_in) <= cap_tier
	})
	.or_else(|| {
		runs().filter(|run| {
			let window = &tiers[run.clone()];
			window.iter().all(|tier| *tier <= close_tier)
				&& window.iter().any(|tier| *tier < close_tier)
				&& tier(bytes(run), fan_in) <= cap_tier
		})
		.min_by_key(|run| bytes(run))
	})
}

impl Remove for MemoryRows {
	fn remove(&self, pairs: Vec<(EncodedKey, CommitVersion)>) -> (Vec<EvictedVersion>, Vec<EncodedKey>) {
		let mut evicted = Vec::new();
		let mut emptied = Vec::new();
		for chunk in chunks_by_key(pairs, REMOVE_CHUNK) {
			let (chunk_evicted, chunk_emptied) = self.remove_chunk(chunk);
			evicted.extend(chunk_evicted);
			emptied.extend(chunk_emptied);
		}
		(evicted, emptied)
	}
}

impl MemoryRows {
	fn remove_chunk(&self, pairs: Vec<(EncodedKey, CommitVersion)>) -> (Vec<EvictedVersion>, Vec<EncodedKey>) {
		let mut dropped: HashMap<EncodedKey, HashSet<CommitVersion>> = HashMap::new();
		let mut below = CommitVersion(0);
		for (key, version) in pairs {
			below = below.max(version);
			dropped.entry(key).or_default().insert(version);
		}

		let _merging = self.merging.lock();
		let mut active = self.active_write();
		let mut closed = self.closed.write();
		let newest: HashMap<&EncodedKey, (CommitVersion, u64)> = dropped
			.keys()
			.filter_map(|key| {
				lookup(
					iter::once(active.rows()).chain(closed.iter().rev().map(|map| map.rows())),
					key,
					CommitVersion(u64::MAX),
				)
				.map(|(version, value)| (key, (version, entry_bytes(key, value))))
			})
			.collect();
		let record = |removed: &Removed| EvictedVersion {
			key: removed.key.clone(),
			version: removed.version,
			value_bytes: value_bytes_of(&removed.value),
			current: newest.get(&removed.key).map(|(version, _)| version) == Some(&removed.version),
		};

		let mut removed = Vec::new();
		if active.min_version().is_some_and(|min| min <= below) {
			removed.extend(active.compact(&dropped));
		}
		for map in closed.iter_mut() {
			if map.min_version() > below {
				continue;
			}
			removed.extend(Arc::make_mut(map).compact(&dropped));
		}
		closed.retain(|map| !map.rows().is_empty());
		let evicted: Vec<EvictedVersion> = removed.iter().map(&record).collect();

		let mut emptied = Vec::new();
		let mut counts = self.counts.lock();
		for key in dropped.keys() {
			let before = newest.get(key).map(|(_, bytes)| *bytes);
			let after = lookup(
				iter::once(active.rows()).chain(closed.iter().rev().map(|map| map.rows())),
				key,
				CommitVersion(u64::MAX),
			)
			.map(|(_, value)| entry_bytes(key, value));
			if after.is_none() {
				emptied.push(key.clone());
			}
			if before.is_some() && after.is_none() {
				counts.keys = counts.keys.saturating_sub(1);
			}
			let (before, after) = (before.unwrap_or(0), after.unwrap_or(0));
			counts.current_bytes = counts.current_bytes.saturating_add(after).saturating_sub(before);
			counts.historical_bytes = counts.historical_bytes.saturating_add(before).saturating_sub(after);
		}
		counts.historical_bytes = counts
			.historical_bytes
			.saturating_sub(removed.iter().map(|removed| entry_bytes(&removed.key, &removed.value)).sum());

		reifydb_assertions! {
			for removed in &evicted {
				assert!(
					dropped.get(&removed.key).is_some_and(|versions| versions.contains(&removed.version)),
					"remove dropped a pair it was not given, so a version some reader still sees is gone \
					 (key={:?}, version={:?})",
					removed.key,
					removed.version
				);
			}
			let reported: HashSet<&EncodedKey> = emptied.iter().collect();
			for key in dropped.keys() {
				let held = iter::once(active.rows())
					.chain(closed.iter().map(|map| map.rows()))
					.any(|rows| rows.versions_for(key).is_some());
				assert!(
					reported.contains(key) != held,
					"remove must report a key as emptied exactly when no map holds it, or the gc queues keep \
					 a gone key or drop a held one (key={key:?}, held={held})"
				);
			}
		}

		(evicted, emptied)
	}
}

fn walk<'a>(
	maps: impl Iterator<Item = &'a RowMap>,
	start: Bound<&[u8]>,
	end: Bound<&[u8]>,
	reverse: bool,
	visit: impl FnMut(&EncodedKey, &[(CommitVersion, &Value)]) -> ControlFlow<()>,
) {
	let ranges = maps.map(|rows| rows.range((start, end)));
	if reverse {
		visit_merged(MergedRows::new(ranges.map(Iterator::rev).collect(), true), visit);
	} else {
		visit_merged(MergedRows::new(ranges.collect(), false), visit);
	}
}

fn visit_merged<'a, I>(
	mut merged: MergedRows<'a, I>,
	mut visit: impl FnMut(&EncodedKey, &[(CommitVersion, &Value)]) -> ControlFlow<()>,
) where
	I: Iterator<Item = (&'a EncodedKey, &'a Versions)>,
{
	let mut versions: Vec<(CommitVersion, &'a Value)> = Vec::new();
	while let Some((key, group)) = merged.next_group() {
		versions.clear();
		versions.extend(group.iter().copied().flat_map(Versions::iter));
		versions.sort_by_key(|(version, _)| Reverse(*version));
		if visit(key, &versions).is_break() {
			return;
		}
	}
}

#[cfg(test)]
mod tests;

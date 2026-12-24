// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod admit;
pub(crate) mod metrics;

use std::{
	collections::BTreeSet,
	sync::atomic::{AtomicU64, Ordering},
	time::Duration as StdDuration,
};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId},
};
use reifydb_runtime::{
	cache::clock::{ClockCache, PutOutcome},
	context::clock::Clock,
	sync::atomic::AtomicU64 as EpochCounter,
};
use reifydb_value::{byte_size::ByteSize, value::duration::Duration};

use self::admit::ReadGate;
use crate::types::{DropMarker, FlushBatch, StagedWrite};

pub(crate) const CACHED_KEYSPACES: [KeyspaceId; 6] = [
	KeyspaceId::GUEST_WINDOW_CELL,
	KeyspaceId::PARTITIONED_RINGBUFFER_META,
	KeyspaceId::LOOKUP_READ,
	KeyspaceId::JOIN_ROW_FORGET,
	KeyspaceId::RINGBUFFER_FORWARD,
	KeyspaceId::PARTITIONED_RINGBUFFER_ENTRY,
];

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PointCacheMetrics {
	pub budget: ByteSize,
	pub resident: ByteSize,
	pub payload: ByteSize,
	pub entries: u64,
	pub hits: u64,
	pub misses: u64,
	pub puts: u64,
	pub removes: u64,
	pub evictions: u64,
	pub refused: u64,
	pub retain_passes: u64,
	pub retain_entries: u64,
	pub retain_time: Duration,
}

#[derive(Default)]
struct Counters {
	hits: AtomicU64,
	misses: AtomicU64,
	puts: AtomicU64,
	removes: AtomicU64,
	refused: AtomicU64,
	retain_passes: AtomicU64,
	retain_entries: AtomicU64,
	retain_nanos: AtomicU64,
}

pub(crate) struct PointCache {
	rows: ClockCache<(OperatorId, EncodedKey), EncodedPodRow>,
	counters: Counters,
	clock: Clock,
	gate: ReadGate,
	persist_epoch: EpochCounter,
}

impl PointCache {
	pub(crate) fn new(budget: ByteSize, admit_reads: u8, clock: Clock) -> Self {
		Self {
			rows: ClockCache::new(budget, weight),
			counters: Counters::default(),
			clock,
			gate: ReadGate::new(budget, admit_reads),
			persist_epoch: EpochCounter::new(0),
		}
	}

	pub(crate) fn epoch(&self) -> u64 {
		self.persist_epoch.load(Ordering::SeqCst)
	}

	pub(crate) fn admit_read(&self, operator: OperatorId, key: &GroupStateKey, row: &EncodedPodRow, seen: u64) {
		if !Self::caches(key) || !self.gate.note_read(operator, key.as_encoded()) {
			return;
		}
		let entry = (operator, key.as_encoded().clone());
		let counter = match self.rows.put(entry.clone(), row.clone()) {
			PutOutcome::Inserted | PutOutcome::Replaced(_) => &self.counters.puts,
			PutOutcome::Refused(_) => &self.counters.refused,
		};
		counter.fetch_add(1, Ordering::Relaxed);
		if self.epoch() != seen {
			self.rows.remove(&entry);
		}
	}

	pub(crate) fn caches(key: &GroupStateKey) -> bool {
		key.keyspace().is_some_and(|keyspace| CACHED_KEYSPACES.contains(&keyspace))
	}

	pub(crate) fn get(&self, operator: OperatorId, key: &GroupStateKey) -> Option<EncodedPodRow> {
		if !Self::caches(key) {
			return None;
		}
		let row = self.rows.get(&(operator, key.as_encoded().clone()));
		let counter = match row {
			Some(_) => &self.counters.hits,
			None => &self.counters.misses,
		};
		counter.fetch_add(1, Ordering::Relaxed);
		row
	}

	pub(crate) fn record_persisted(&self, batch: &FlushBatch) {
		self.persist_epoch.fetch_add(1, Ordering::SeqCst);
		let dropped: BTreeSet<OperatorId> = batch
			.drops
			.iter()
			.map(|marker| match marker {
				DropMarker::OperatorState(operator) => *operator,
			})
			.collect();
		let forgotten: BTreeSet<(OperatorId, GroupId)> = batch.forgotten.iter().copied().collect();
		if !dropped.is_empty() || !forgotten.is_empty() {
			let started = self.clock.instant();
			let mut removed = 0u64;
			self.rows.retain(|(operator, key), _| {
				let keep = !dropped.contains(operator) && !in_forgotten(&forgotten, *operator, key);
				removed += u64::from(!keep);
				keep
			});
			let took = started.elapsed();
			self.counters.retain_passes.fetch_add(1, Ordering::Relaxed);
			self.counters.retain_entries.fetch_add(removed, Ordering::Relaxed);
			self.counters.retain_nanos.fetch_add(took.as_nanos() as u64, Ordering::Relaxed);
		}
		for (operator, key, write) in &batch.writes {
			if !Self::caches(key) || in_forgotten(&forgotten, *operator, key.as_encoded()) {
				continue;
			}
			let entry = (*operator, key.as_encoded().clone());
			match write {
				StagedWrite::Set(row) => {
					if !self.rows.contains_key(&entry) {
						continue;
					}
					let counter = match self.rows.put(entry, row.clone()) {
						PutOutcome::Inserted | PutOutcome::Replaced(_) => &self.counters.puts,
						PutOutcome::Refused(_) => &self.counters.refused,
					};
					counter.fetch_add(1, Ordering::Relaxed);
				}
				StagedWrite::Remove => {
					if self.rows.remove(&entry).is_some() {
						self.counters.removes.fetch_add(1, Ordering::Relaxed);
					}
				}
			}
		}
	}

	pub(crate) fn metrics(&self) -> PointCacheMetrics {
		let memory = self.rows.memory_usage();
		let counters = &self.counters;
		PointCacheMetrics {
			budget: self.rows.budget(),
			resident: memory.resident,
			payload: memory.payload,
			entries: memory.entries.as_u64(),
			hits: counters.hits.load(Ordering::Relaxed),
			misses: counters.misses.load(Ordering::Relaxed),
			puts: counters.puts.load(Ordering::Relaxed),
			removes: counters.removes.load(Ordering::Relaxed),
			evictions: self.rows.evictions(),
			refused: counters.refused.load(Ordering::Relaxed),
			retain_passes: counters.retain_passes.load(Ordering::Relaxed),
			retain_entries: counters.retain_entries.load(Ordering::Relaxed),
			retain_time: Duration::from_std(StdDuration::from_nanos(
				counters.retain_nanos.load(Ordering::Relaxed),
			)),
		}
	}
}

fn in_forgotten(forgotten: &BTreeSet<(OperatorId, GroupId)>, operator: OperatorId, key: &EncodedKey) -> bool {
	!forgotten.is_empty()
		&& OperatorStateKey::decode_inner(key.as_slice())
			.is_some_and(|(group, _, _)| forgotten.contains(&(operator, group)))
}

fn weight(key: &(OperatorId, EncodedKey), row: &EncodedPodRow) -> usize {
	key.1.as_slice().len() + row.len()
}

#[cfg(test)]
mod tests;

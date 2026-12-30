// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod metrics;

use std::{
	collections::BTreeMap,
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicU64, Ordering},
	},
	time::Duration as StdDuration,
};

use dashmap::{DashMap, Entry};
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_filter::adaptive::AdaptiveKeyFilter;
use reifydb_model::{
	interface::catalog::flow::OperatorId, key::operator::state::GroupStateKey, util::bloom::hash_item,
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_store_api::operator::types::StagedWrite;
use reifydb_value::{byte_size::ByteSize, value::duration::Duration};

use crate::actor::{Waker, filter::KeyFilterMessage};

pub(crate) const FILTER_KEYS_MIN: u64 = 1024;

pub(crate) const FILTER_HEADROOM: u64 = 2;

pub(crate) const FILTER_FILL_TRIGGER: f64 = 0.4;

pub(crate) const FILTER_SCAN_SLICE: usize = 4096;

pub(crate) fn key_hash(key: &EncodedKey) -> u64 {
	hash_item(&key.as_slice())
}

pub(crate) struct OperatorFilter {
	pub(crate) keys: AdaptiveKeyFilter,
	queued: AtomicBool,
}

impl OperatorFilter {
	fn new() -> Self {
		Self {
			keys: AdaptiveKeyFilter::new(),
			queued: AtomicBool::new(false),
		}
	}

	pub(crate) fn take_queued(&self) {
		self.queued.store(false, Ordering::Release);
	}

	pub(crate) fn is_stale(&self) -> bool {
		let metrics = self.keys.metrics();
		!metrics.enabled || metrics.fill_ratio > FILTER_FILL_TRIGGER
	}
}

pub(crate) enum Screen {
	NotReady,
	Ready(Vec<bool>),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KeyFilterMetrics {
	pub operators: u64,
	pub not_ready_operators: u64,
	pub bytes: ByteSize,
	pub absent_keys: u64,
	pub maybe_keys: u64,
	pub false_positive_keys: u64,
	pub not_ready_keys: u64,
	pub builds: u64,
	pub build_keys: u64,
	pub build_time: Duration,
	pub not_ready_time: Duration,
}

#[derive(Default)]
struct Counters {
	absent_keys: AtomicU64,
	maybe_keys: AtomicU64,
	false_positive_keys: AtomicU64,
	not_ready_keys: AtomicU64,
	builds: AtomicU64,
	build_keys: AtomicU64,
	build_nanos: AtomicU64,
	not_ready_nanos: AtomicU64,
}

#[derive(Default)]
pub(crate) struct KeyFilters {
	operators: DashMap<OperatorId, Arc<OperatorFilter>>,
	waker: Mutex<Option<Waker<KeyFilterMessage>>>,
	counters: Counters,
}

impl KeyFilters {
	pub(crate) fn attach(&self, waker: Waker<KeyFilterMessage>) {
		*self.waker.lock() = Some(waker);
	}

	pub(crate) fn get(&self, operator: OperatorId) -> Option<Arc<OperatorFilter>> {
		self.operators.get(&operator).map(|entry| Arc::clone(entry.value()))
	}

	fn entry(&self, operator: OperatorId) -> Arc<OperatorFilter> {
		if let Some(filter) = self.get(operator) {
			return filter;
		}
		let (filter, created) = match self.operators.entry(operator) {
			Entry::Occupied(entry) => (Arc::clone(entry.get()), false),
			Entry::Vacant(entry) => {
				(Arc::clone(entry.insert(Arc::new(OperatorFilter::new())).value()), true)
			}
		};
		if created {
			self.wake(operator, &filter);
		}
		filter
	}

	fn wake(&self, operator: OperatorId, filter: &OperatorFilter) {
		if filter.queued.swap(true, Ordering::AcqRel) {
			return;
		}
		let waker = self.waker.lock().clone();
		if let Some(waker) = waker {
			waker.wake(KeyFilterMessage::Due(operator));
		}
	}

	pub(crate) fn screen(&self, operator: OperatorId, keys: &[&EncodedKey]) -> Screen {
		let filter = self.entry(operator);
		if !filter.keys.is_enabled() {
			return Screen::NotReady;
		}
		let maybe: Vec<bool> = keys.iter().map(|key| filter.keys.may_contain(key_hash(key))).collect();
		let absent = maybe.iter().filter(|maybe| !**maybe).count() as u64;
		self.counters.absent_keys.fetch_add(absent, Ordering::Relaxed);
		Screen::Ready(maybe)
	}

	pub(crate) fn fetched(&self, screen: &Screen, asked: usize, found: usize) {
		match screen {
			Screen::NotReady => {
				self.counters.not_ready_keys.fetch_add(asked as u64, Ordering::Relaxed);
			}
			Screen::Ready(_) => {
				self.counters.maybe_keys.fetch_add(asked as u64, Ordering::Relaxed);
				self.counters
					.false_positive_keys
					.fetch_add(asked.saturating_sub(found) as u64, Ordering::Relaxed);
			}
		}
	}

	pub(crate) fn record_persisted(&self, writes: &[(OperatorId, GroupStateKey, StagedWrite)]) {
		let mut grouped: BTreeMap<OperatorId, Vec<u64>> = BTreeMap::new();
		for (operator, key, write) in writes {
			if let StagedWrite::Set(_) = write {
				grouped.entry(*operator).or_default().push(key_hash(key.as_encoded()));
			}
		}
		for (operator, hashes) in grouped {
			let filter = self.entry(operator);
			filter.keys.add_many(&hashes);
			if filter.keys.is_enabled() && filter.is_stale() {
				self.wake(operator, &filter);
			}
		}
	}

	pub(crate) fn drop_operator(&self, operator: OperatorId) {
		self.operators.remove(&operator);
	}

	pub(crate) fn built(&self, keys: u64, took: Duration, not_ready: Option<Duration>) {
		self.counters.builds.fetch_add(1, Ordering::Relaxed);
		self.counters.build_keys.fetch_add(keys, Ordering::Relaxed);
		self.counters.build_nanos.fetch_add(nanos(took), Ordering::Relaxed);
		if let Some(not_ready) = not_ready {
			self.counters.not_ready_nanos.fetch_add(nanos(not_ready), Ordering::Relaxed);
		}
	}

	pub(crate) fn metrics(&self) -> KeyFilterMetrics {
		let mut operators = 0u64;
		let mut not_ready_operators = 0u64;
		let mut bits = 0u64;
		for entry in self.operators.iter() {
			let metrics = entry.value().keys.metrics();
			operators += 1;
			if !metrics.enabled {
				not_ready_operators += 1;
			}
			bits += metrics.size_bits;
		}
		let counters = &self.counters;
		KeyFilterMetrics {
			operators,
			not_ready_operators,
			bytes: ByteSize::from_bytes(bits / 8),
			absent_keys: counters.absent_keys.load(Ordering::Relaxed),
			maybe_keys: counters.maybe_keys.load(Ordering::Relaxed),
			false_positive_keys: counters.false_positive_keys.load(Ordering::Relaxed),
			not_ready_keys: counters.not_ready_keys.load(Ordering::Relaxed),
			builds: counters.builds.load(Ordering::Relaxed),
			build_keys: counters.build_keys.load(Ordering::Relaxed),
			build_time: Duration::from_std(StdDuration::from_nanos(
				counters.build_nanos.load(Ordering::Relaxed),
			)),
			not_ready_time: Duration::from_std(StdDuration::from_nanos(
				counters.not_ready_nanos.load(Ordering::Relaxed),
			)),
		}
	}
}

fn nanos(duration: Duration) -> u64 {
	duration.to_std().as_nanos() as u64
}

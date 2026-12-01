// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	hash::{Hash, Hasher},
	sync::Arc,
};

use reifydb_core::{
	metrics::{collect::MetricsCollector, sample::MetricsSample},
	util::budget::MemoryBudget,
};
use reifydb_runtime::sync::{mutex::Mutex, rwlock::RwLock};
use reifydb_value::byte_size::ByteSize;
use rustc_hash::{FxHashMap, FxHasher};

#[cfg(test)]
use crate::tier::range::{MaterializeInterlock, ServeInterlock};
use crate::{
	coverage::{entry::Entry, index::CoverageIndex, plan::GapHistogram, retraction::Retractions},
	tier::range::{
		Partition, PoolInner, Progress, RESERVE_DIVISOR, RangeBucketMetrics, RangeComposition, RangeConfig,
		RangeDomain, RangeMetrics, RangeShardMetrics, RangeTier, Shard, account, entry_footprint,
	},
};

#[derive(Clone, Copy)]
enum Ceiling {
	Limit,
	Reserve,
}

const GAP_SLOTS: [&str; 8] =
	["count_0", "count_1", "count_2", "count_3", "count_4", "count_5_8", "count_9_16", "count_17_plus"];

impl<D: RangeDomain> RangeTier<D> {
	pub fn new(config: RangeConfig) -> Option<Self> {
		let shard_bytes = config.shard_bytes?;
		Some(Self {
			inner: Arc::new(PoolInner {
				shards: build_shards::<D>(config, shard_bytes),
				coverage: RwLock::new(CoverageIndex::new()),
				retractions: Retractions::new(),
				head_changes: Retractions::new(),
				gap_guard: config.gap_guard,
				coverage_bytes: config.coverage_bytes.unwrap_or(shard_bytes).as_bytes(),
				coverage_intervals: config.coverage_intervals,
				#[cfg(test)]
				interlock: None,
				#[cfg(test)]
				serve_interlock: None,
			}),
		})
	}

	#[cfg(test)]
	pub(crate) fn with_interlock(config: RangeConfig, interlock: MaterializeInterlock<D>) -> Option<Self> {
		let shard_bytes = config.shard_bytes?;
		Some(Self {
			inner: Arc::new(PoolInner {
				shards: build_shards::<D>(config, shard_bytes),
				coverage: RwLock::new(CoverageIndex::new()),
				retractions: Retractions::new(),
				head_changes: Retractions::new(),
				gap_guard: config.gap_guard,
				coverage_bytes: config.coverage_bytes.unwrap_or(shard_bytes).as_bytes(),
				coverage_intervals: config.coverage_intervals,
				interlock: Some(interlock),
				serve_interlock: None,
			}),
		})
	}

	#[cfg(test)]
	pub(crate) fn with_serve_interlock(config: RangeConfig, interlock: ServeInterlock<D>) -> Option<Self> {
		let shard_bytes = config.shard_bytes?;
		Some(Self {
			inner: Arc::new(PoolInner {
				shards: build_shards::<D>(config, shard_bytes),
				coverage: RwLock::new(CoverageIndex::new()),
				retractions: Retractions::new(),
				head_changes: Retractions::new(),
				gap_guard: config.gap_guard,
				coverage_bytes: config.coverage_bytes.unwrap_or(shard_bytes).as_bytes(),
				coverage_intervals: config.coverage_intervals,
				interlock: None,
				serve_interlock: Some(interlock),
			}),
		})
	}

	#[cfg(test)]
	pub(super) fn fire_serve_interlock(&self) {
		if let Some(interlock) = self.inner.serve_interlock.as_ref() {
			interlock(self);
		}
	}

	pub fn shard_index(&self, partition: &D::Partition) -> usize {
		let mut hasher = FxHasher::default();
		partition.hash(&mut hasher);
		(hasher.finish() % self.inner.shards.len() as u64) as usize
	}

	pub(super) fn shard(&self, index: usize) -> &Mutex<Shard<D>> {
		&self.inner.shards[index]
	}

	pub(super) fn shard_for(&self, partition: &D::Partition) -> &Mutex<Shard<D>> {
		&self.inner.shards[self.shard_index(partition)]
	}

	pub(super) fn all_shards(&self) -> &[Mutex<Shard<D>>] {
		&self.inner.shards
	}

	pub(super) fn coverage(&self) -> &RwLock<CoverageIndex<D::Dimension, D::Key>> {
		&self.inner.coverage
	}

	pub fn retractions(&self) -> u64 {
		self.inner.retractions.token()
	}

	pub(super) fn retractions_unchanged(&self, token: u64) -> bool {
		self.inner.retractions.unchanged(token)
	}

	pub(super) fn enforce_coverage_limits(
		&self,
		coverage: &mut CoverageIndex<D::Dimension, D::Key>,
		dimension: D::Dimension,
	) {
		if coverage.enforce_limits(dimension, self.inner.coverage_intervals, self.inner.coverage_bytes) {
			self.record_retraction();
		}
	}

	pub(super) fn record_retraction(&self) {
		self.inner.retractions.record()
	}

	pub fn head_token(&self) -> u64 {
		self.inner.head_changes.token()
	}

	pub(super) fn head_unchanged(&self, token: u64) -> bool {
		self.inner.head_changes.unchanged(token)
	}

	pub(super) fn record_head_change(&self) {
		self.inner.head_changes.record()
	}

	pub(super) fn gap_guard(&self) -> usize {
		self.inner.gap_guard
	}

	pub(super) fn evict_to_capacity(&self, shard: usize) {
		self.evict_down_to(shard, Ceiling::Limit)
	}

	pub fn relieve(&self) {
		for index in 0..self.inner.shards.len() {
			self.evict_down_to(index, Ceiling::Reserve);
		}
	}

	fn evict_down_to(&self, shard: usize, ceiling: Ceiling) {
		loop {
			let victims = self.pick_victims(shard, ceiling);
			if victims.is_empty() {
				return;
			}
			for (victim, progress) in victims {
				self.retract_partition(&victim);
				#[cfg(test)]
				if let Some(interlock) = self.inner.interlock.as_ref() {
					interlock(self, victim);
				}
				if !self.drop_unpinned(shard, &victim, progress) {
					return;
				}
			}
		}
	}

	fn pick_victims(&self, index: usize, ceiling: Ceiling) -> Vec<(D::Partition, Progress)> {
		let shard = self.shard(index).lock();
		let cap = match ceiling {
			Ceiling::Limit => shard.budget.limit().as_bytes(),
			Ceiling::Reserve => shard.reserve,
		};
		let used = shard.budget.used().as_bytes();
		if used <= cap {
			return Vec::new();
		}
		let releasing = Self::releases_removals();
		let mut candidates: Vec<(u64, D::Partition, Progress, u64)> = shard
			.partitions
			.iter()
			.filter(|(_, partition)| partition.pinned.has_victim(releasing))
			.map(|(id, partition)| (partition.tick, *id, partition.progress(), partition.bytes as u64))
			.collect();
		candidates.sort_unstable_by_key(|(tick, _, _, _)| *tick);
		let mut owed = used - cap;
		let mut victims = Vec::with_capacity(candidates.len());
		for (_, id, progress, bytes) in candidates {
			victims.push((id, progress));
			if bytes >= owed {
				break;
			}
			owed -= bytes;
		}
		victims
	}

	pub(super) fn releases_removals() -> bool {
		!D::pins_removals()
	}

	fn retract_partition(&self, victim: &D::Partition) {
		let (start, end) = D::span(victim);
		let mut coverage = self.coverage().write();
		coverage.drop_overlapping(D::dimension(victim), &start, &end);
		self.record_retraction();
	}

	fn drop_unpinned(&self, index: usize, victim: &D::Partition, progress: Progress) -> bool {
		let mut shard = self.shard(index).lock();
		let Shard {
			partitions,
			budget,
			metrics,
			bucket_metrics,
			..
		} = &mut *shard;
		let emptied = {
			let Some(partition) = partitions.get_mut(victim) else {
				return true;
			};
			if partition.progress() != progress {
				return false;
			}

			let releasing = Self::releases_removals();
			let Partition {
				entries,
				pinned,
				bytes,
				covered,
				..
			} = partition;
			*covered = false;
			let mut freed = 0usize;
			entries.retain(|key, entry| {
				if !entry.evictable(releasing) {
					return true;
				}
				freed += entry_footprint(key, entry);
				pinned.remove(entry);
				false
			});
			let held = *bytes;
			account(bytes, budget, held, held - freed);
			entries.is_empty()
		};
		if emptied && let Some(gone) = partitions.remove(victim) {
			budget.release(ByteSize::from_bytes(gone.bytes as u64));
		}
		metrics.evictions += 1;
		bucket_metrics[D::metric_bucket(victim)].evictions += 1;
		true
	}

	pub fn resident_bytes(&self) -> ByteSize {
		let total = self.all_shards().iter().map(|shard| shard.lock().budget.used().as_bytes()).sum();
		ByteSize::from_bytes(total)
	}

	pub fn composition(&self) -> RangeComposition {
		let mut composition = RangeComposition::default();
		for shard in self.all_shards() {
			for partition in shard.lock().partitions.values() {
				for entry in partition.entries.values() {
					match entry {
						Entry::Row(_) => composition.rows += 1,
						Entry::Deleted => composition.deleted += 1,
						Entry::Absent => composition.absent += 1,
					}
				}
				composition.removals += partition.pinned.removals();
				composition.total += partition.pinned.total();
				composition.victim |= partition.pinned.has_victim(Self::releases_removals());
			}
		}
		composition
	}

	pub fn intervals(&self) -> usize {
		self.coverage().read().intervals()
	}

	pub fn partitions(&self) -> usize {
		self.all_shards().iter().map(|shard| shard.lock().partitions.len()).sum()
	}

	pub fn entries(&self) -> usize {
		self.all_shards()
			.iter()
			.map(|shard| {
				shard.lock().partitions.values().map(|partition| partition.entries.len()).sum::<usize>()
			})
			.sum()
	}

	pub fn shard_limit_bytes(&self) -> ByteSize {
		self.inner.shards[0].lock().budget.limit()
	}

	pub fn metrics(&self) -> RangeMetrics {
		let mut total = RangeMetrics::default();
		for shard in self.all_shards() {
			accumulate(&mut total, &shard.lock().metrics);
		}
		total
	}

	pub fn shard_metrics(&self) -> Vec<RangeShardMetrics> {
		let mut out = Vec::with_capacity(self.inner.shards.len());
		for (index, shard) in self.inner.shards.iter().enumerate() {
			let shard = shard.lock();
			let entries = shard.partitions.values().map(|partition| partition.entries.len()).sum();
			out.push(RangeShardMetrics {
				shard: index,
				used: shard.budget.used(),
				limit: shard.budget.limit(),
				partitions: shard.partitions.len(),
				entries,
				counters: shard.metrics,
			});
		}
		out
	}

	pub fn bucket_metrics(&self) -> Vec<RangeBucketMetrics<D>> {
		let mut used = vec![0u64; D::METRIC_BUCKETS];
		let mut partitions = vec![0usize; D::METRIC_BUCKETS];
		let mut intervals = vec![0usize; D::METRIC_BUCKETS];
		let mut entries = vec![0usize; D::METRIC_BUCKETS];
		let mut counters = vec![RangeMetrics::default(); D::METRIC_BUCKETS];

		let mut resident: Vec<D::Partition> = Vec::new();
		for shard in self.all_shards() {
			let shard = shard.lock();
			for (id, partition) in &shard.partitions {
				let bucket = D::metric_bucket(id);
				used[bucket] += partition.bytes as u64;
				partitions[bucket] += 1;
				entries[bucket] += partition.entries.len();
				resident.push(*id);
			}
			for (bucket, source) in shard.bucket_metrics.iter().enumerate() {
				accumulate(&mut counters[bucket], source);
			}
		}

		{
			let coverage = self.coverage().read();
			for id in resident {
				let Some(set) = coverage.set(D::dimension(&id)) else {
					continue;
				};
				let (start, end) = D::span(&id);
				intervals[D::metric_bucket(&id)] += set.count_overlapping(&start, &end);
			}
		}

		let empty = RangeMetrics::default();
		(0..D::METRIC_BUCKETS)
			.filter(|bucket| partitions[*bucket] > 0 || counters[*bucket] != empty)
			.map(|bucket| RangeBucketMetrics {
				bucket: D::metric_bucket_at(bucket),
				used: ByteSize::from_bytes(used[bucket]),
				partitions: partitions[bucket],
				intervals: intervals[bucket],
				entries: entries[bucket],
				counters: counters[bucket],
			})
			.collect()
	}

	pub fn complete_partitions(&self) -> Vec<usize> {
		let mut resident: Vec<Vec<D::Partition>> = Vec::with_capacity(self.inner.shards.len());
		for shard in self.all_shards() {
			resident.push(shard.lock().partitions.keys().copied().collect());
		}
		let coverage = self.coverage().read();
		resident.iter()
			.map(|ids| {
				ids.iter()
					.filter(|id| {
						let (start, span_end) = D::span(id);
						let end = span_end;
						start.lowest()
							.and_then(|start| {
								coverage.set(D::dimension(id))
									.and_then(|set| set.covering(&start))
							})
							.is_some_and(|claim| claim.end >= end)
					})
					.count()
			})
			.collect()
	}

	pub fn coverage_bytes(&self) -> ByteSize {
		ByteSize::from_bytes(self.coverage().read().bytes())
	}

	pub fn gap_histogram(&self) -> GapHistogram {
		let mut merged = GapHistogram::new();
		for shard in self.all_shards() {
			merged.merge(&shard.lock().gaps);
		}
		merged
	}

	#[cfg(test)]
	pub fn tallied_bytes(&self) -> ByteSize {
		let total = self
			.all_shards()
			.iter()
			.map(|shard| {
				shard.lock().partitions.values().map(|partition| partition.bytes as u64).sum::<u64>()
			})
			.sum();
		ByteSize::from_bytes(total)
	}
}

impl<D: RangeDomain> MetricsCollector for RangeTier<D> {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		let counters = self.metrics();
		out.push(MetricsSample::heap(D::SCOPE, "resident_bytes", self.resident_bytes()));
		out.push(MetricsSample::heap(D::SCOPE, "coverage_bytes", self.coverage_bytes()));
		out.push(MetricsSample::count(D::SCOPE, "resident_intervals", self.intervals() as u64));
		out.push(MetricsSample::count(D::SCOPE, "resident_partitions", self.partitions() as u64));
		out.push(MetricsSample::count(D::SCOPE, "resident_entries", self.entries() as u64));
		out.push(MetricsSample::counter(D::SCOPE, "hits", counters.hits));
		out.push(MetricsSample::counter(D::SCOPE, "misses", counters.misses));
		out.push(MetricsSample::counter(D::SCOPE, "exempt", counters.exempt));
		out.push(MetricsSample::counter(D::SCOPE, "materializes", counters.materializes));
		out.push(MetricsSample::counter(D::SCOPE, "materializes_refused", counters.materializes_refused));
		out.push(MetricsSample::counter(D::SCOPE, "materializes_raced", counters.materializes_raced));
		out.push(MetricsSample::counter(D::SCOPE, "evictions", counters.evictions));
		out.push(MetricsSample::counter(D::SCOPE, "point_hits", counters.point_hits));
		out.push(MetricsSample::counter(D::SCOPE, "point_absences", counters.point_absences));
		out.push(MetricsSample::counter(D::SCOPE, "point_misses", counters.point_misses));
		out.push(MetricsSample::bytes(D::SCOPE, "shard_limit_bytes", self.shard_limit_bytes()));
		for (index, shard) in self.inner.shards.iter().enumerate() {
			out.push(MetricsSample::bytes(
				format!("{}::shard::{index:02}", D::SCOPE),
				"used_bytes",
				shard.lock().budget.used(),
			));
		}
		for keyspace in self.bucket_metrics() {
			let scope = format!("{}::keyspace::{}", D::SCOPE, D::metric_bucket_name(keyspace.bucket));
			out.push(MetricsSample::bytes(scope.clone(), "used_bytes", keyspace.used));
			out.push(MetricsSample::count(scope.clone(), "partitions", keyspace.partitions as u64));
			out.push(MetricsSample::count(scope.clone(), "entries", keyspace.entries as u64));
			out.push(MetricsSample::counter(scope.clone(), "hits", keyspace.counters.hits));
			out.push(MetricsSample::counter(scope.clone(), "misses", keyspace.counters.misses));
			out.push(MetricsSample::counter(scope.clone(), "exempt", keyspace.counters.exempt));
			out.push(MetricsSample::counter(scope.clone(), "materializes", keyspace.counters.materializes));
			out.push(MetricsSample::counter(scope.clone(), "evictions", keyspace.counters.evictions));
			out.push(MetricsSample::counter(scope.clone(), "point_hits", keyspace.counters.point_hits));
			out.push(MetricsSample::counter(
				scope.clone(),
				"point_absences",
				keyspace.counters.point_absences,
			));
			out.push(MetricsSample::counter(scope, "point_misses", keyspace.counters.point_misses));
		}
		let gaps = self.gap_histogram();
		out.push(MetricsSample::counter(D::GAP_SCOPE, "scans", gaps.scans()));
		out.push(MetricsSample::counter(D::GAP_SCOPE, "degraded", gaps.degraded()));
		for (slot, count) in GAP_SLOTS.iter().zip(gaps.slots().iter()) {
			out.push(MetricsSample::counter(D::GAP_SCOPE, slot, *count));
		}
		if let Some(median) = gaps.median() {
			out.push(MetricsSample::count(D::GAP_SCOPE, "median", median as u64));
		}
	}
}

fn accumulate(target: &mut RangeMetrics, source: &RangeMetrics) {
	target.hits += source.hits;
	target.misses += source.misses;
	target.exempt += source.exempt;
	target.materializes += source.materializes;
	target.materializes_refused += source.materializes_refused;
	target.materializes_raced += source.materializes_raced;
	target.evictions += source.evictions;
	target.point_hits += source.point_hits;
	target.point_absences += source.point_absences;
	target.point_misses += source.point_misses;
}

fn build_shards<D: RangeDomain>(config: RangeConfig, shard_bytes: ByteSize) -> Box<[Mutex<Shard<D>>]> {
	let shard_count = config.shards.max(1);
	let byte_cap = ByteSize::from_bytes(shard_bytes.as_bytes().max(1));
	(0..shard_count)
		.map(|_| {
			Mutex::new(Shard {
				partitions: FxHashMap::default(),
				budget: MemoryBudget::new(byte_cap),
				reserve: byte_cap.as_bytes() - byte_cap.as_bytes() / RESERVE_DIVISOR,
				next_tick: 0,
				writes: 0,
				gaps: GapHistogram::new(),
				metrics: RangeMetrics::default(),
				bucket_metrics: vec![RangeMetrics::default(); D::METRIC_BUCKETS].into_boxed_slice(),
			})
		})
		.collect::<Vec<_>>()
		.into_boxed_slice()
}

#[cfg(test)]
mod tests;

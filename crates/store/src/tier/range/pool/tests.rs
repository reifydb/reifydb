// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeMap,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering as AtomicOrdering},
	},
};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::state::{KeyspaceId, OperatorStateKey, group::GroupId, range::keyspace_inner_range},
		typed::{OpaqueKey, range::KeyRange},
	},
	metrics::{
		collect::MetricsCollector,
		sample::{MetricsSample, Reading},
	},
};
use reifydb_runtime::sync::rwlock::RwLock;
use reifydb_value::{byte_size::ByteSize, count::Count, util::hash::Hash128};

use super::build_shards;
use crate::{
	coverage::{
		entry::{Entry, PinnedCount},
		index::CoverageIndex,
		interval::Interval,
		plan::{ScanPlan, gap_guard::GapGuard},
		retraction::Retractions,
	},
	tier::range::{
		Partition, PoolInner, RESERVE_DIVISOR, RangeConfig, RangeDomain, RangeTier, Shard,
		coverage_intervals::CoverageIntervals,
		entry_footprint, partition_overhead,
		tests::{MaterializeInterlock, ServeInterlock, TestDomain as D, TestPartition},
	},
};

const PARTITION_OVERHEAD: usize = partition_overhead::<D>();

const OP_A: OperatorId = OperatorId(1);
fn group_a() -> GroupId {
	GroupId::hashed(Hash128(10))
}

fn config(limit_bytes: u64, shards: usize) -> RangeConfig {
	RangeConfig {
		shard_bytes: Some(ByteSize::from_bytes(limit_bytes)),
		shards,
		gap_guard: GapGuard::DEFAULT,
		coverage_bytes: None,
		coverage_intervals: CoverageIntervals::DEFAULT,
	}
}

fn tier(limit_bytes: u64, shards: usize) -> RangeTier<D> {
	RangeTier::<D>::new(config(limit_bytes, shards)).expect("a tier with a byte budget must be constructed")
}

fn roomy() -> RangeTier<D> {
	tier(ByteSize::from_mib(1).as_bytes(), 1)
}

fn key(keyspace: KeyspaceId, suffix: &[u8]) -> EncodedKey {
	OperatorStateKey::inner_encoded(group_a(), keyspace, suffix).into_encoded()
}

fn row(body: &str) -> EncodedPodRow {
	EncodedPodRow::new(body.as_bytes())
}

fn part(keyspace: KeyspaceId) -> TestPartition {
	TestPartition {
		dimension: OP_A,
		group: group_a(),
		keyspace,
	}
}

fn cost(rows: &[(EncodedKey, Entry<EncodedPodRow>)]) -> usize {
	PARTITION_OVERHEAD + rows.iter().map(|(key, entry)| entry_footprint(key, entry)).sum::<usize>()
}

fn seed(tier: &RangeTier<D>, id: TestPartition, rows: Vec<(EncodedKey, Entry<EncodedPodRow>)>) {
	let index = tier.shard_index(&id);
	{
		let mut shard = tier.shard(index).lock();
		let tick = shard.next_tick;
		shard.next_tick = tick + 1;
		let Shard {
			partitions,
			budget,
			..
		} = &mut *shard;
		let slot = partitions.entry(id).or_insert_with(|| {
			budget.charge(ByteSize::from_bytes(PARTITION_OVERHEAD as u64));
			Partition {
				entries: BTreeMap::new(),
				pinned: PinnedCount::new(),
				bytes: PARTITION_OVERHEAD,
				tick,
				created: tick,
				materializes: 0,
				last_write: 0,
				covered: true,
				unswept: 0,
			}
		});
		slot.tick = tick;
		slot.materializes += 1;
		slot.covered = true;
		for (key, entry) in rows {
			let footprint = entry_footprint(&key, &entry);
			slot.pinned.insert(&entry);
			slot.bytes += footprint;
			budget.charge(ByteSize::from_bytes(footprint as u64));
			slot.entries.insert(key, entry);
		}
	}
	let (start, end) = id.span();
	tier.coverage().write().extend(id.dimension, start, end);
}

fn resident(tier: &RangeTier<D>, key: &EncodedKey) -> Option<Entry<EncodedPodRow>> {
	let id = TestPartition::of(OP_A, key);
	let index = tier.shard_index(&id);
	let shard = tier.shard(index).lock();
	shard.partitions.get(&id).and_then(|partition| partition.entries.get(key).cloned())
}

fn probe(tier: &RangeTier<D>, key: &EncodedKey) -> Option<Option<EncodedPodRow>> {
	if let Some(entry) = resident(tier, key) {
		return Some(entry.value().cloned());
	}
	let covered = tier.coverage().read().contains(OP_A, key);
	if covered {
		Some(None)
	} else {
		None
	}
}

fn claims(tier: &RangeTier<D>) -> Vec<Interval<OpaqueKey>> {
	tier.coverage().read().set(OP_A).map(|set| set.iter().collect()).unwrap_or_default()
}

fn scan_plan(gaps: usize, degraded: bool) -> ScanPlan<OpaqueKey> {
	ScanPlan {
		segments: Vec::new(),
		gaps,
		exempted: 0,
		degraded,
	}
}

fn reading(out: &[MetricsSample], scope: &str, metric: &str) -> Option<Reading> {
	out.iter().find(|sample| sample.scope == scope && sample.metric == metric).map(|sample| sample.reading.clone())
}

#[test]
fn eviction_retracts_the_claim_it_drops_the_rows_of() {
	let k = key(KeyspaceId::ACCUMULATOR, b"a");
	let rows = vec![(k.clone(), Entry::row(row("v")))];
	let tier = tier(cost(&rows) as u64 - 1, 1);
	seed(&tier, part(KeyspaceId::ACCUMULATOR), rows);

	assert_eq!(probe(&tier, &k), Some(Some(row("v"))), "the seeded row must be resident to begin with");

	tier.evict_to_capacity(0);

	assert_eq!(probe(&tier, &k), None, "an evicted key must fall through, never answer proven absent");
	assert_eq!(tier.intervals(), 0, "the claim over the evicted span must be gone");
	assert_eq!(tier.entries(), 0);
	assert_eq!(tier.partitions(), 0);
	assert_eq!(tier.metrics().evictions, 1);
	assert_eq!(tier.retractions(), 1, "the shrink must be visible to a materialize still in flight");
}

#[test]
fn eviction_never_drops_an_unflushed_removal() {
	let live = key(KeyspaceId::ACCUMULATOR, b"a");
	let gone = key(KeyspaceId::ACCUMULATOR, b"b");
	let rows = vec![(live.clone(), Entry::row(row("v"))), (gone.clone(), Entry::deleted())];
	let tier = tier(cost(&rows) as u64 - 1, 1);
	seed(&tier, part(KeyspaceId::ACCUMULATOR), rows);

	tier.evict_to_capacity(0);

	assert_eq!(resident(&tier, &gone), Some(Entry::Deleted), "the unflushed removal must still be resident");
	assert_eq!(tier.entries(), 1, "only the evictable row may be dropped");
	assert_eq!(probe(&tier, &live), None, "the dropped row falls through");
	assert_eq!(tier.partitions(), 1, "a partition holding a pinned entry is never removed");
}

#[test]
fn a_partition_that_survives_eviction_must_re_prove_coverage_before_it_caches_again() {
	let live = key(KeyspaceId::ACCUMULATOR, b"a");
	let gone = key(KeyspaceId::ACCUMULATOR, b"b");
	let late = key(KeyspaceId::ACCUMULATOR, b"c");
	let rows = vec![(live.clone(), Entry::row(row("v"))), (gone.clone(), Entry::deleted())];
	let tier = tier(cost(&rows) as u64 - 1, 1);
	seed(&tier, part(KeyspaceId::ACCUMULATOR), rows);

	tier.evict_to_capacity(0);

	assert_eq!(resident(&tier, &gone), Some(Entry::Deleted), "the fixture must leave the partition standing");
	assert_eq!(tier.intervals(), 0, "and must leave it holding no claim");
	let settled = tier.metrics().evictions;

	tier.overwrite_run(TestPartition::of(OP_A, &late), vec![(late.clone(), row("late"))]);

	assert_eq!(
		tier.metrics().evictions,
		settled,
		"an admitted write the shard has no room for is evicted again at once: the treadmill that \
		 pins the tier at its cap"
	);
	assert_eq!(resident(&tier, &late), None, "and the unproven row must not be resident");
}

#[test]
fn a_tier_at_its_limit_frees_nothing_for_itself_until_the_reserve_pass_runs() {
	let cold = key(KeyspaceId::ACCUMULATOR, b"a");
	let hot = key(KeyspaceId::EMIT, b"b");
	let cold_rows = vec![(cold.clone(), Entry::row(row("v")))];
	let hot_rows = vec![(hot.clone(), Entry::row(row("v")))];
	let total = (cost(&cold_rows) + cost(&hot_rows)) as u64;
	let tier = tier(total, 1);

	seed(&tier, part(KeyspaceId::ACCUMULATOR), cold_rows);
	seed(&tier, part(KeyspaceId::EMIT), hot_rows.clone());
	assert_eq!(tier.resident_bytes(), ByteSize::from_bytes(total), "the fixture must sit exactly at the limit");

	tier.evict_to_capacity(0);

	assert_eq!(tier.metrics().evictions, 0, "a tier at its limit is not over it, so the write path frees nothing");
	assert_eq!(tier.resident_bytes(), ByteSize::from_bytes(total), "and leaves no room for a read fill to charge");

	tier.relieve();

	let reserve = total - total / RESERVE_DIVISOR;
	assert_eq!(tier.metrics().evictions, 1, "the reserve pass must evict the coldest partition, and only it");
	assert!(
		tier.resident_bytes().as_bytes() <= reserve,
		"the pass must clear the reserve: {} bytes held against a {} byte mark",
		tier.resident_bytes().as_bytes(),
		reserve
	);
	assert_eq!(probe(&tier, &cold), None, "the evicted partition falls through");
	assert_eq!(probe(&tier, &hot), Some(Some(row("v"))), "the most recently seeded partition survives");
}

#[test]
fn a_scan_that_misses_a_partition_must_not_arm_write_through_on_it() {
	let live = key(KeyspaceId::ACCUMULATOR, b"a");
	let gone = key(KeyspaceId::ACCUMULATOR, b"b");
	let late = key(KeyspaceId::ACCUMULATOR, b"c");
	let rows = vec![(live.clone(), Entry::row(row("v"))), (gone.clone(), Entry::deleted())];
	let tier = tier(cost(&rows) as u64 - 1, 1);
	seed(&tier, part(KeyspaceId::ACCUMULATOR), rows);

	tier.evict_to_capacity(0);
	assert_eq!(resident(&tier, &gone), Some(Entry::Deleted), "the fixture must leave the partition standing");
	assert_eq!(tier.intervals(), 0, "and must leave it holding no claim");

	let range = keyspace_inner_range(group_a(), KeyspaceId::ACCUMULATOR);
	let scan = tier.plan_scan(OP_A, &KeyRange::from(&range)).expect("the keyspace range must be plannable");
	assert!(scan.gaps() > 0, "the fixture must plan a miss, or the arming is not under test");
	let settled = tier.metrics().evictions;

	tier.overwrite_run(TestPartition::of(OP_A, &late), vec![(late.clone(), row("late"))]);

	assert_eq!(
		tier.metrics().evictions,
		settled,
		"a miss must not admit the write: an admitted one is evicted again at once, and that \
		 eviction retracts the claim the next read fill pays for"
	);
	assert_eq!(resident(&tier, &late), None, "and the unproven row must not be resident");
}

#[test]
fn an_entirely_pinned_partition_is_never_offered_as_a_victim() {
	let first = key(KeyspaceId::ACCUMULATOR, b"a");
	let second = key(KeyspaceId::ACCUMULATOR, b"b");
	let rows = vec![(first, Entry::deleted()), (second, Entry::deleted())];
	let tier = tier(cost(&rows) as u64 - 1, 1);
	seed(&tier, part(KeyspaceId::ACCUMULATOR), rows);

	tier.evict_to_capacity(0);

	assert_eq!(tier.entries(), 2, "nothing was evictable");
	assert_eq!(tier.metrics().evictions, 0, "no partition may be counted as evicted");
	assert_eq!(tier.retractions(), 0, "a claim must not be withdrawn over rows that stay");
	assert_eq!(tier.intervals(), 1, "the surviving removals keep their interval authoritative");
}

#[test]
fn a_materialize_that_claims_the_span_again_stops_the_rows_being_dropped() {
	let k = key(KeyspaceId::ACCUMULATOR, b"a");
	let rows = vec![(k.clone(), Entry::row(row("v")))];
	let fired = Arc::new(AtomicBool::new(false));
	let tier = RangeTier::<D>::with_interlock(
		config(cost(&rows) as u64 - 1, 1),
		Box::new(move |tier, id| {
			if fired.swap(true, AtomicOrdering::SeqCst) {
				return;
			}
			seed(tier, id, vec![(key(KeyspaceId::ACCUMULATOR, b"z"), Entry::row(row("late")))]);
		}),
	)
	.expect("a tier with a byte budget must be constructed");
	seed(&tier, part(KeyspaceId::ACCUMULATOR), rows);

	tier.evict_to_capacity(0);

	assert_eq!(probe(&tier, &k), Some(Some(row("v"))), "the raced rows must survive untouched");
	assert_eq!(tier.entries(), 2, "the materialize's row joined them rather than replacing them");
	assert_eq!(tier.metrics().evictions, 0, "a raced pass evicts nothing");
}

#[test]
fn eviction_releases_exactly_the_bytes_the_insert_charged() {
	let hot = key(KeyspaceId::EMIT, b"b");
	let cold = key(KeyspaceId::ACCUMULATOR, b"a");
	let cold_rows = vec![(cold.clone(), Entry::row(row("aaaaaaaa")))];
	let hot_rows = vec![(hot.clone(), Entry::row(row("b")))];
	let total = cost(&cold_rows) + cost(&hot_rows);
	let tier = tier(total as u64 - 1, 1);

	seed(&tier, part(KeyspaceId::ACCUMULATOR), cold_rows.clone());
	seed(&tier, part(KeyspaceId::EMIT), hot_rows.clone());

	assert_eq!(tier.resident_bytes(), ByteSize::from_bytes(total as u64));
	assert_eq!(tier.tallied_bytes(), tier.resident_bytes());

	tier.evict_to_capacity(0);

	assert_eq!(
		tier.resident_bytes(),
		ByteSize::from_bytes(cost(&hot_rows) as u64),
		"only the surviving partition may still be charged"
	);
	assert_eq!(tier.tallied_bytes(), tier.resident_bytes(), "the tally must follow the budget");
	assert!(resident(&tier, &hot).is_some(), "the least recently seeded partition is the victim");
}

#[test]
fn eviction_drops_the_claim_that_coalesced_across_two_partitions() {
	let cold = key(KeyspaceId::ACCUMULATOR, b"a");
	let hot = key(KeyspaceId::EMIT, b"b");
	let cold_rows = vec![(cold.clone(), Entry::row(row("v")))];
	let hot_rows = vec![(hot.clone(), Entry::row(row("v")))];
	let tier = tier((cost(&cold_rows) + cost(&hot_rows)) as u64 - 1, 1);

	seed(&tier, part(KeyspaceId::ACCUMULATOR), cold_rows);
	seed(&tier, part(KeyspaceId::EMIT), hot_rows);
	assert_eq!(tier.intervals(), 1, "two touching partitions must coalesce into one claim");

	tier.evict_to_capacity(0);

	assert!(claims(&tier).is_empty(), "the coalesced claim must go whole");
	assert!(tier.intervals() <= 1, "retraction must never raise the interval count");
	assert_eq!(probe(&tier, &cold), None, "the evicted partition falls through");
	assert_eq!(probe(&tier, &hot), Some(Some(row("v"))), "the survivor still answers from ram");
}

#[test]
fn the_gap_histogram_merges_every_shard_it_was_recorded_on() {
	let tier = tier(ByteSize::from_mib(1).as_bytes(), 2);
	tier.shard(0).lock().gaps.record(&scan_plan(0, false));
	tier.shard(1).lock().gaps.record(&scan_plan(3, true));

	let merged = tier.gap_histogram();

	assert_eq!(merged.scans(), 2, "both shards must be counted");
	assert_eq!(merged.slots()[0], 1, "the gapless scan lands in the first slot");
	assert_eq!(merged.slots()[3], 1, "the three-gap scan lands in its own slot");
	assert_eq!(merged.degraded(), 1, "the abandoned plan must be visible");
}

#[test]
fn collect_reports_the_shape_signals_under_their_ratified_names() {
	let tier = roomy();
	seed(&tier, part(KeyspaceId::ACCUMULATOR), vec![(key(KeyspaceId::ACCUMULATOR, b"a"), Entry::row(row("v")))]);
	tier.shard(0).lock().gaps.record(&scan_plan(2, false));

	let mut out = Vec::new();
	tier.collect(&mut out);

	assert_eq!(reading(&out, "operator_range", "resident_intervals"), Some(Reading::Count(Count::new(1))));
	assert_eq!(reading(&out, "operator_range", "resident_partitions"), Some(Reading::Count(Count::new(1))));
	assert_eq!(reading(&out, "operator_range", "resident_entries"), Some(Reading::Count(Count::new(1))));
	assert!(reading(&out, "operator_range", "materializes").is_some());
	assert!(reading(&out, "operator_range", "materializes_refused").is_some());
	assert!(reading(&out, "operator_range", "materializes_raced").is_some());
	assert!(reading(&out, "operator_range", "fills").is_none(), "the old name must not survive");
	assert!(reading(&out, "operator_range", "resident_buckets").is_none());
	assert_eq!(reading(&out, "operator_range::gaps", "scans"), Some(Reading::Count(Count::new(1))));
	assert_eq!(reading(&out, "operator_range::gaps", "count_2"), Some(Reading::Count(Count::new(1))));
}

impl<D: RangeDomain> RangeTier<D> {
	pub(crate) fn tallied_bytes(&self) -> ByteSize {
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

impl<D: RangeDomain> RangeTier<D> {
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

	pub(crate) fn fire_serve_interlock(&self) {
		if let Some(interlock) = self.inner.serve_interlock.as_ref() {
			interlock(self);
		}
	}
}

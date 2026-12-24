// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::BTreeMap};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::state::{KeyspaceId, OperatorStateKey, group::GroupId},
		typed::Edge,
	},
};
use reifydb_value::{byte_size::ByteSize, util::hash::Hash128};

use crate::cache::{
	coverage::entry::{Entry, PinnedCount},
	range::{
		Partition, RangeConfig, RangeTier, entry_footprint, partition_overhead,
		tests::{TestDomain as D, TestPartition},
	},
};

const PARTITION_OVERHEAD: usize = partition_overhead::<D>();

const OP_A: OperatorId = OperatorId(1);
const CACHED: KeyspaceId = KeyspaceId::ACCUMULATOR;
const UNCACHED: KeyspaceId = KeyspaceId::CUSTOM_UNMANAGED;

fn group_a() -> GroupId {
	GroupId::hashed(Hash128(10))
}

fn tier() -> RangeTier<D> {
	RangeTier::<D>::new(RangeConfig {
		shard_bytes: Some(ByteSize::from_mib(1)),
		shards: 1,
		..RangeConfig::testing()
	})
	.expect("a tier with a byte budget must be constructed")
}

fn key(keyspace: KeyspaceId, suffix: &[u8]) -> EncodedKey {
	OperatorStateKey::inner_encoded(group_a(), keyspace, suffix).into_encoded()
}

fn row(body: &str) -> EncodedPodRow {
	EncodedPodRow::new(body.as_bytes())
}

fn partition(keyspace: KeyspaceId) -> TestPartition {
	TestPartition {
		dimension: OP_A,
		group: group_a(),
		keyspace,
	}
}

fn participate(tier: &RangeTier<D>, id: TestPartition) {
	let mut shard = tier.shard_for(&id).lock();
	if shard.partitions.contains_key(&id) {
		return;
	}
	shard.budget.charge(ByteSize::from_bytes(PARTITION_OVERHEAD as u64));
	shard.partitions.insert(
		id,
		Partition {
			entries: BTreeMap::new(),
			pinned: PinnedCount::new(),
			bytes: PARTITION_OVERHEAD,
			tick: 0,
			created: 0,
			materializes: 0,
			last_write: 0,
			covered: true,
			unswept: 0,
		},
	);
}

fn seat(tier: &RangeTier<D>, id: TestPartition, at: &EncodedKey, entry: Entry<EncodedPodRow>) {
	participate(tier, id);
	let mut shard = tier.shard_for(&id).lock();
	let charged = entry_footprint(at, &entry);
	shard.budget.charge(ByteSize::from_bytes(charged as u64));
	let target = shard.partitions.get_mut(&id).expect("the partition was just seated");
	target.pinned.insert(&entry);
	target.bytes += charged;
	target.entries.insert(at.clone(), entry);
}

fn claim(tier: &RangeTier<D>, start: &EncodedKey, end: &EncodedKey) {
	tier.coverage().write().extend(OP_A, Edge::Key(start.clone()), Edge::Key(end.clone()));
}

fn point_hits(tier: &RangeTier<D>, id: &TestPartition) -> u64 {
	tier.shard_for(id).lock().metrics.point_hits
}

fn point_misses(tier: &RangeTier<D>, id: &TestPartition) -> u64 {
	tier.shard_for(id).lock().metrics.point_misses
}

#[test]
fn the_three_outcomes_are_reached_deliberately_for_one_key() {
	let tier = tier();
	let id = partition(CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);

	assert_eq!(tier.lookup(OP_A, &at), None, "an uncovered key must say nothing");

	claim(&tier, &key(CACHED, b"a"), &key(CACHED, b"z"));
	assert_eq!(tier.lookup(OP_A, &at), Some(None), "a covered key with no row is a proven absence");

	seat(&tier, id, &at, Entry::row(row("v")));
	assert_eq!(tier.lookup(OP_A, &at), Some(Some(row("v"))), "a resident row must be returned");
}

#[test]
fn a_proven_absence_inside_a_claim_needs_no_entry_at_all() {
	let tier = tier();
	let id = partition(CACHED);
	participate(&tier, id);
	claim(&tier, &key(CACHED, b"a"), &key(CACHED, b"z"));

	assert_eq!(tier.lookup(OP_A, &key(CACHED, b"m")), Some(None));
	assert_eq!(point_hits(&tier, &id), 1, "a proven absence is a hit, not a miss");
}

#[test]
fn a_key_outside_every_claim_falls_through_rather_than_answering_absent() {
	let tier = tier();
	let id = partition(CACHED);
	participate(&tier, id);
	claim(&tier, &key(CACHED, b"a"), &key(CACHED, b"c"));

	assert_eq!(tier.lookup(OP_A, &key(CACHED, b"m")), None);
	assert_eq!(point_misses(&tier, &id), 1);
}

#[test]
fn a_resident_row_answers_with_no_claim_standing_over_it() {
	let tier = tier();
	let id = partition(CACHED);
	let at = key(CACHED, b"m");
	seat(&tier, id, &at, Entry::row(row("v")));

	assert!(tier.coverage().read().set(OP_A).is_none(), "the fixture must claim nothing");
	assert_eq!(tier.lookup(OP_A, &at), Some(Some(row("v"))));
}

#[test]
fn a_removal_the_flush_has_not_seen_answers_a_definitive_absence() {
	let tier = tier();
	let id = partition(CACHED);
	let at = key(CACHED, b"m");
	seat(&tier, id, &at, Entry::deleted());

	assert_eq!(tier.lookup(OP_A, &at), Some(None));
	assert_eq!(point_hits(&tier, &id), 1);
}

#[test]
fn a_flushed_absence_answers_a_definitive_absence() {
	let tier = tier();
	let id = partition(CACHED);
	let at = key(CACHED, b"m");
	seat(&tier, id, &at, Entry::absent());

	assert_eq!(tier.lookup(OP_A, &at), Some(None));
	assert_eq!(point_hits(&tier, &id), 1);
}

#[test]
fn a_removal_and_a_row_at_the_same_key_never_answer_alike() {
	let tier = tier();
	let id = partition(CACHED);
	let present = key(CACHED, b"m");
	let removed = key(CACHED, b"n");
	seat(&tier, id, &present, Entry::row(row("v")));
	seat(&tier, id, &removed, Entry::deleted());

	assert_eq!(tier.lookup(OP_A, &present), Some(Some(row("v"))));
	assert_eq!(tier.lookup(OP_A, &removed), Some(None));
}

#[test]
fn a_claim_withdrawn_between_the_two_steps_is_not_a_proven_absence() {
	let tier = tier();
	let id = partition(CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);
	claim(&tier, &key(CACHED, b"a"), &key(CACHED, b"z"));

	let withdrawing = tier.clone();
	let outside = key(CACHED, b"zz");
	arm_absence_interlock(move || {
		withdrawing.mark_deleted_run(TestPartition::of(OP_A, &outside), &[outside.clone()])
	});

	assert_eq!(
		tier.lookup(OP_A, &at),
		None,
		"a claim was withdrawn mid-read, so this tier can no longer speak for the key"
	);
	assert_eq!(point_misses(&tier, &id), 1);
}

#[test]
fn a_batched_range_lookup_misses_when_a_retraction_races_it() {
	let tier = tier();
	let id = partition(CACHED);
	let seated = key(CACHED, b"m");
	let unseated = key(CACHED, b"n");
	seat(&tier, id, &seated, Entry::row(row("v")));
	claim(&tier, &key(CACHED, b"a"), &key(CACHED, b"z"));

	let withdrawing = tier.clone();
	let outside = key(CACHED, b"zz");
	arm_absence_interlock(move || {
		withdrawing.mark_deleted_run(TestPartition::of(OP_A, &outside), &[outside.clone()])
	});

	assert_eq!(
		tier.lookup_run(id, &[seated, unseated]),
		vec![Some(Some(row("v"))), None],
		"a claim was withdrawn mid-run, so this tier can no longer speak for the unseated key"
	);
	assert_eq!(point_misses(&tier, &id), 1);
}

#[test]
fn a_row_materialized_between_the_two_steps_is_answered_rather_than_missed() {
	let tier = tier();
	let id = partition(CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);
	claim(&tier, &key(CACHED, b"a"), &key(CACHED, b"z"));

	let writing = tier.clone();
	let landing = at.clone();
	arm_absence_interlock(move || {
		writing.overwrite_run(TestPartition::of(OP_A, &landing), vec![(landing.clone(), row("v"))])
	});

	assert_eq!(tier.lookup(OP_A, &at), Some(Some(row("v"))));
}

#[test]
fn a_batched_range_lookup_answers_a_row_that_lands_between_its_two_steps() {
	let tier = tier();
	let id = partition(CACHED);
	let landing = key(CACHED, b"m");
	let untouched = key(CACHED, b"n");
	participate(&tier, id);
	claim(&tier, &key(CACHED, b"a"), &key(CACHED, b"z"));

	let writing = tier.clone();
	let written = landing.clone();
	arm_absence_interlock(move || {
		writing.overwrite_run(TestPartition::of(OP_A, &written), vec![(written.clone(), row("v"))])
	});

	assert_eq!(tier.lookup_run(id, &[landing, untouched]), vec![Some(Some(row("v"))), Some(None)]);
}

#[test]
fn an_eviction_between_the_two_steps_is_not_a_proven_absence() {
	let per_entry = entry_footprint(&key(CACHED, b"f0"), &Entry::row(row("v")));
	let tier = RangeTier::<D>::new(RangeConfig {
		shard_bytes: Some(ByteSize::from_bytes((PARTITION_OVERHEAD + 2 * per_entry) as u64)),
		shards: 1,
		..RangeConfig::testing()
	})
	.expect("a tier with a byte budget must be constructed");
	let id = partition(CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);
	claim(&tier, &key(CACHED, b"a"), &key(CACHED, b"z"));
	for index in 0..4 {
		seat(&tier, id, &key(CACHED, format!("f{index}").as_bytes()), Entry::row(row("v")));
	}

	assert!(
		tier.shard_for(&id).lock().budget.over_budget(),
		"the fixture must be over budget, or the eviction is a no-op and this test proves nothing"
	);
	assert_eq!(tier.lookup(OP_A, &at), Some(None), "the claim must answer absent before the eviction");

	let evicting = tier.clone();
	arm_absence_interlock(move || evicting.evict_to_capacity(0));

	assert_eq!(
		tier.lookup(OP_A, &at),
		None,
		"the eviction withdrew the claim mid-read, so this tier can no longer speak for the key"
	);
}

#[test]
fn a_key_too_short_to_name_a_partition_is_declined() {
	let tier = tier();
	assert_eq!(tier.lookup(OP_A, &EncodedKey::new(b"short")), None);
}

#[test]
fn a_keyspace_that_is_never_cached_is_declined_even_under_a_claim() {
	let tier = tier();
	let id = partition(UNCACHED);
	let at = key(UNCACHED, b"m");
	seat(&tier, id, &at, Entry::row(row("v")));
	claim(&tier, &key(UNCACHED, b"a"), &key(UNCACHED, b"z"));

	assert_eq!(tier.lookup(OP_A, &at), None);
}

#[test]
fn an_operator_with_no_coverage_at_all_falls_through() {
	let tier = tier();
	participate(&tier, partition(CACHED));

	assert_eq!(tier.lookup(OP_A, &key(CACHED, b"m")), None);
}

#[test]
fn a_hit_bumps_the_keyspace_counter_of_its_own_keyspace() {
	let tier = tier();
	let id = partition(CACHED);
	let at = key(CACHED, b"m");
	seat(&tier, id, &at, Entry::row(row("v")));

	tier.lookup(OP_A, &at);

	let shard = tier.shard_for(&id).lock();
	assert_eq!(shard.bucket_metrics[CACHED.0 as usize].point_hits, 1);
	assert_eq!(shard.bucket_metrics[UNCACHED.0 as usize].point_hits, 0);
}

#[test]
fn a_batched_range_lookup_charges_the_counters_single_lookups_would() {
	let (run, single) = (tier(), tier());
	let id = partition(CACHED);
	let keys = [key(CACHED, b"m"), key(CACHED, b"n"), key(CACHED, b"p"), key(CACHED, b"zz")];
	for twin in [&run, &single] {
		seat(twin, id, &keys[0], Entry::row(row("v")));
		seat(twin, id, &keys[1], Entry::deleted());
		claim(twin, &key(CACHED, b"a"), &key(CACHED, b"z"));
	}

	let batched = run.lookup_run(id, &keys);
	let singles: Vec<_> = keys.iter().map(|at| single.lookup(OP_A, at)).collect();
	let counters = |tier: &RangeTier<D>| {
		let shard = tier.shard_for(&id).lock();
		(shard.metrics, shard.bucket_metrics[CACHED.0 as usize])
	};

	assert_eq!(batched, vec![Some(Some(row("v"))), Some(None), Some(None), None]);
	assert_eq!(batched, singles);
	assert_eq!(counters(&run), counters(&single));
}

thread_local! {
	static ABSENCE_INTERLOCK: RefCell<Option<Box<dyn Fn()>>> =
		const { RefCell::new(None) };
}

fn arm_absence_interlock(hook: impl Fn() + 'static) {
	ABSENCE_INTERLOCK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

pub(crate) fn absence_interlock() {
	let hook = ABSENCE_INTERLOCK.with(|slot| slot.borrow_mut().take());
	if let Some(hook) = hook {
		hook();
	}
}

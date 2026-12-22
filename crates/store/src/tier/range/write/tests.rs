// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::RefCell,
	collections::BTreeMap,
	slice,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::state::{KeyspaceId, OperatorStateKey, group::GroupId},
		typed::{Edge, OpaqueKey},
	},
};
use reifydb_value::{byte_size::ByteSize, util::hash::Hash128};

use crate::{
	coverage::{
		entry::{Entry, PinnedCount},
		interval::Interval,
	},
	tier::range::{
		Partition, RangeConfig, RangeTier, entry_footprint, partition_overhead,
		tests::{TestDomain as D, TestPartition},
		write::MARKER_SWEEP_LIMIT,
	},
};

const PARTITION_OVERHEAD: usize = partition_overhead::<D>();

const OP_A: OperatorId = OperatorId(1);
const OP_B: OperatorId = OperatorId(2);
const CACHED: KeyspaceId = KeyspaceId::ACCUMULATOR;
const OTHER: KeyspaceId = KeyspaceId::EMIT;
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

fn partition(operator: OperatorId, keyspace: KeyspaceId) -> TestPartition {
	TestPartition {
		dimension: operator,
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

fn claim(tier: &RangeTier<D>, operator: OperatorId, start: &EncodedKey, end: &EncodedKey) {
	tier.coverage().write().extend(operator, Edge::Key(start.clone()), Edge::Key(end.clone()));
}

fn residency(tier: &RangeTier<D>, id: &TestPartition, at: &EncodedKey) -> Option<Entry<EncodedPodRow>> {
	tier.shard_for(id).lock().partitions.get(id).and_then(|target| target.entries.get(at)).cloned()
}

fn pinned(tier: &RangeTier<D>, id: &TestPartition) -> PinnedCount {
	tier.shard_for(id).lock().partitions.get(id).map(|target| target.pinned).unwrap_or_default()
}

fn bytes(tier: &RangeTier<D>, id: &TestPartition) -> usize {
	tier.shard_for(id).lock().partitions.get(id).map(|target| target.bytes).unwrap_or(0)
}

fn has_partition(tier: &RangeTier<D>, id: &TestPartition) -> bool {
	tier.shard_for(id).lock().partitions.contains_key(id)
}

fn resident_entries(tier: &RangeTier<D>) -> usize {
	tier.all_shards()
		.iter()
		.map(|shard| shard.lock().partitions.values().map(|target| target.entries.len()).sum::<usize>())
		.sum()
}

fn covers(tier: &RangeTier<D>, operator: OperatorId, at: &EncodedKey) -> bool {
	tier.coverage().read().contains(operator, at)
}

fn intervals(tier: &RangeTier<D>, operator: OperatorId) -> Vec<Interval<OpaqueKey>> {
	tier.coverage().read().set(operator).map(|set| set.iter().collect()).unwrap_or_default()
}

fn island(at: &EncodedKey) -> Interval<OpaqueKey> {
	Interval::new(Edge::Key(at.clone()), Edge::just_past(at))
}

#[test]
fn overwrite_into_a_partition_taking_part_in_no_claim_stores_nothing() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");

	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("v"))]);

	assert!(!has_partition(&tier, &id), "an ignored overwrite must not conjure a partition");
	assert_eq!(residency(&tier, &id, &at), None);
	assert!(intervals(&tier, OP_A).is_empty());
}

#[test]
fn overwrite_never_grows_a_claim() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);

	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("v"))]);

	assert_eq!(residency(&tier, &id, &at), Some(Entry::Row(row("v"))));
	assert!(intervals(&tier, OP_A).is_empty(), "an overwrite claimed a span the writer never observed");
	assert!(!covers(&tier, OP_A, &at));
}

#[test]
fn overwrite_replaces_a_row_and_charges_only_the_difference() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);

	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("v"))]);
	let one = bytes(&tier, &id);
	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("w"))]);

	assert_eq!(residency(&tier, &id, &at), Some(Entry::Row(row("w"))));
	assert_eq!(bytes(&tier, &id), one, "an equal-sized replacement must not move the tally");
	assert_eq!(pinned(&tier, &id).total(), 1, "a replacement is one entry, not two");
}

#[test]
fn insert_into_an_uncovered_gap_makes_a_one_key_island_that_does_not_widen() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);

	tier.insert(OP_A, at.clone(), row("v"));

	assert_eq!(residency(&tier, &id, &at), Some(Entry::Row(row("v"))));
	assert_eq!(intervals(&tier, OP_A), vec![island(&at)]);
	assert!(!covers(&tier, OP_A, &key(CACHED, b"l")), "the island widened below its key");
	assert!(!covers(&tier, OP_A, &key(CACHED, b"n")), "the island widened above its key");
}

#[test]
fn insert_inside_a_claim_joins_it_without_fragmenting_it() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);
	claim(&tier, OP_A, &key(CACHED, b"a"), &key(CACHED, b"z"));
	let before = intervals(&tier, OP_A);

	tier.insert(OP_A, at.clone(), row("v"));

	assert_eq!(residency(&tier, &id, &at), Some(Entry::Row(row("v"))));
	assert_eq!(intervals(&tier, OP_A), before, "an insert inside a claim must leave it alone");
}

#[test]
fn insert_into_a_partition_taking_part_in_no_claim_claims_nothing() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");

	tier.insert(OP_A, at.clone(), row("v"));

	assert_eq!(residency(&tier, &id, &at), None);
	assert!(intervals(&tier, OP_A).is_empty());
}

#[test]
fn mark_deleted_inside_a_claim_stores_a_pinned_removal_it_charges_for() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);
	claim(&tier, OP_A, &key(CACHED, b"a"), &key(CACHED, b"z"));
	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("v"))]);
	let before = tier.retractions();

	tier.mark_deleted_run(TestPartition::of(OP_A, &at), &[at.clone()]);

	assert_eq!(
		residency(&tier, &id, &at),
		Some(Entry::Deleted),
		"a removal the flush has not seen must never be stored as a proven absence"
	);
	assert_eq!(pinned(&tier, &id).removals(), 1);
	assert!(!pinned(&tier, &id).has_victim(false), "eviction must not be offered an unflushed removal");
	assert!(bytes(&tier, &id) > PARTITION_OVERHEAD, "the removal must stay charged to the budget");
	assert_eq!(tier.lookup(OP_A, &at), Some(None), "a removal answers a read outright");
	assert!(covers(&tier, OP_A, &at), "the claim around a removal stays standing");
	assert_eq!(tier.retractions(), before, "a removal inside a claim withdraws nothing");
}

#[test]
fn mark_deleted_outside_a_claim_shrinks_coverage_instead_of_storing_an_absence() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);
	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("v"))]);
	let before = tier.retractions();

	tier.mark_deleted_run(TestPartition::of(OP_A, &at), &[at.clone()]);

	assert_eq!(residency(&tier, &id, &at), None, "a removal outside a claim must store nothing");
	assert!(
		tier.retractions() > before,
		"a materialize reading the persistent tier right now would reinstate the removed row"
	);
	assert_eq!(tier.lookup(OP_A, &at), None, "an uncovered removal must fall through");
	assert_eq!(pinned(&tier, &id), PinnedCount::new());
	assert_eq!(bytes(&tier, &id), PARTITION_OVERHEAD, "the dropped row must be released");
}

#[test]
fn mark_deleted_in_a_partition_taking_part_in_no_claim_touches_nothing() {
	let tier = tier();
	let at = key(CACHED, b"m");
	let before = tier.retractions();

	tier.mark_deleted_run(TestPartition::of(OP_A, &at), &[at.clone()]);

	assert_eq!(tier.retractions(), before);
	assert!(!has_partition(&tier, &partition(OP_A, CACHED)));
}

#[test]
fn retract_leaves_a_proven_absence_where_a_removal_stood() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);
	claim(&tier, OP_A, &key(CACHED, b"a"), &key(CACHED, b"z"));
	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("v"))]);
	tier.mark_deleted_run(TestPartition::of(OP_A, &at), &[at.clone()]);

	tier.retract(OP_A, &at);

	assert_eq!(
		residency(&tier, &id, &at),
		Some(Entry::Absent),
		"an erased key lets a stale in-flight row back in under a fresh claim"
	);
	assert_eq!(pinned(&tier, &id).removals(), 0, "a flushed removal must be reclaimable");
	assert!(pinned(&tier, &id).has_victim(false));
	assert_eq!(pinned(&tier, &id).total(), 1, "the key is still one entry, not zero");
	assert_eq!(tier.lookup(OP_A, &at), Some(None));
}

#[test]
fn retract_leaves_a_proven_absence_where_no_entry_stood() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);

	tier.retract(OP_A, &at);

	assert_eq!(residency(&tier, &id, &at), Some(Entry::Absent));
	assert_eq!(pinned(&tier, &id).total(), 1);
}

#[test]
fn retract_replaces_a_row_the_flush_removed() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);
	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("v"))]);

	tier.retract(OP_A, &at);

	assert_eq!(residency(&tier, &id, &at), Some(Entry::Absent));
	assert_eq!(tier.lookup(OP_A, &at), Some(None));
}

fn numbered(index: usize) -> EncodedKey {
	key(CACHED, &[b"m".as_slice(), &(index as u32).to_be_bytes()].concat())
}

#[test]
fn flushed_removals_inside_a_claim_are_swept_once_they_reach_the_limit() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	participate(&tier, id);
	claim(&tier, OP_A, &key(CACHED, b"a"), &key(CACHED, b"z"));
	let keys: Vec<EncodedKey> = (0..MARKER_SWEEP_LIMIT).map(numbered).collect();
	let before = tier.retractions();

	tier.retract_run(id, &keys[..keys.len() - 1]);
	assert_eq!(resident_entries(&tier), keys.len() - 1, "below the limit every marker must stay");
	assert_eq!(tier.retractions(), before, "below the limit nothing is withdrawn");

	tier.retract_run(id, &keys[keys.len() - 1..]);
	assert_eq!(resident_entries(&tier), 0, "at the limit every marker inside the claim must go");
	assert_eq!(tier.retractions(), before + 1, "a sweep must refuse every read planned before it");
	assert_eq!(bytes(&tier, &id), PARTITION_OVERHEAD, "a swept marker must be released from the budget");
	assert_eq!(pinned(&tier, &id).total(), 0);
	assert_eq!(tier.lookup(OP_A, &keys[0]), Some(None), "the claim must still prove a swept key absent");
}

#[test]
fn a_sweep_keeps_every_marker_that_still_carries_meaning() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	participate(&tier, id);
	claim(&tier, OP_A, &key(CACHED, b"m"), &key(CACHED, b"z"));
	let outside = key(CACHED, b"b");
	let pending = key(CACHED, b"n");
	tier.retract_run(id, &[outside.clone()]);
	tier.overwrite_run(id, vec![(pending.clone(), row("v"))]);
	tier.mark_deleted_run(id, &[pending.clone()]);
	let keys: Vec<EncodedKey> = (0..MARKER_SWEEP_LIMIT).map(numbered).collect();

	tier.retract_run(id, &keys);

	assert_eq!(residency(&tier, &id, &outside), Some(Entry::Absent), "a marker outside a claim must stay");
	assert_eq!(residency(&tier, &id, &pending), Some(Entry::Deleted), "an unflushed removal must stay");
	assert_eq!(resident_entries(&tier), 2, "every marker inside the claim must go");
}

#[test]
fn removals_flushed_in_many_runs_never_leave_more_markers_than_the_limit() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	participate(&tier, id);
	claim(&tier, OP_A, &key(CACHED, b"a"), &key(CACHED, b"z"));

	for run in 0..100 {
		let keys: Vec<EncodedKey> = (run * 100..(run + 1) * 100).map(numbered).collect();
		tier.retract_run(id, &keys);
		assert!(resident_entries(&tier) < MARKER_SWEEP_LIMIT, "markers must stay under the limit");
	}
}

#[test]
fn retract_in_a_partition_taking_part_in_no_claim_stores_nothing() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");

	tier.retract(OP_A, &at);

	assert!(!has_partition(&tier, &id));
}

#[test]
fn overwrite_of_a_removal_restores_the_row_and_releases_its_pin() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);
	claim(&tier, OP_A, &key(CACHED, b"a"), &key(CACHED, b"z"));
	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("v"))]);
	tier.mark_deleted_run(TestPartition::of(OP_A, &at), &[at.clone()]);
	assert_eq!(pinned(&tier, &id).removals(), 1);

	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("w"))]);

	assert_eq!(residency(&tier, &id, &at), Some(Entry::Row(row("w"))));
	assert_eq!((pinned(&tier, &id).removals(), pinned(&tier, &id).total()), (0, 1));
	assert_eq!(tier.lookup(OP_A, &at), Some(Some(row("w"))));
}

#[test]
fn invalidate_operator_clears_claims_partitions_entries_and_pinned_removals() {
	let tier = tier();
	let live = partition(OP_A, CACHED);
	let second = partition(OP_A, OTHER);
	let other_operator = partition(OP_B, CACHED);
	let at = key(CACHED, b"m");
	let elsewhere = key(OTHER, b"m");
	for id in [live, second, other_operator] {
		participate(&tier, id);
	}
	claim(&tier, OP_A, &key(CACHED, b"a"), &key(CACHED, b"z"));
	claim(&tier, OP_A, &key(OTHER, b"a"), &key(OTHER, b"z"));
	claim(&tier, OP_B, &key(CACHED, b"a"), &key(CACHED, b"z"));
	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("v"))]);
	tier.overwrite_run(TestPartition::of(OP_A, &elsewhere), vec![(elsewhere.clone(), row("v"))]);
	tier.overwrite_run(TestPartition::of(OP_B, &at), vec![(at.clone(), row("v"))]);
	tier.mark_deleted_run(TestPartition::of(OP_A, &elsewhere), &[elsewhere.clone()]);
	assert_eq!(pinned(&tier, &second).removals(), 1);
	let charged = tier.shard_for(&live).lock().budget.used();
	let before = tier.retractions();

	tier.invalidate_dimensions_where(|candidate| *candidate == OP_A);

	assert!(intervals(&tier, OP_A).is_empty(), "a purged operator must hold no claim");
	assert!(!has_partition(&tier, &live));
	assert!(!has_partition(&tier, &second), "a partition holding a pinned removal must go too");
	assert!(tier.retractions() > before, "a materialize in flight against the purge must refuse");
	assert!(
		tier.shard_for(&live).lock().budget.used() < charged,
		"a purge that never releases its bytes starves every other partition"
	);
	assert!(has_partition(&tier, &other_operator), "another operator must be untouched");
	assert_eq!(residency(&tier, &other_operator, &at), Some(Entry::Row(row("v"))));
	assert!(covers(&tier, OP_B, &at));
}

fn seat_unclaimed(tier: &RangeTier<D>, id: TestPartition) {
	let mut shard = tier.shard_for(&id).lock();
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
			covered: false,
			unswept: 0,
		},
	);
}

fn seat_unclaimed_holding(tier: &RangeTier<D>, id: TestPartition, at: &EncodedKey, entry: Entry<EncodedPodRow>) {
	seat_unclaimed(tier, id);
	let mut shard = tier.shard_for(&id).lock();
	shard.budget.charge(ByteSize::from_bytes(PARTITION_OVERHEAD as u64));
	let charged = entry_footprint(at, &entry);
	shard.budget.charge(ByteSize::from_bytes(charged as u64));
	let target = shard.partitions.get_mut(&id).expect("the partition was just seated");
	target.pinned.insert(&entry);
	target.bytes += charged;
	target.entries.insert(at.clone(), entry);
}

type RunSnapshot = (
	Vec<Option<Entry<EncodedPodRow>>>,
	PinnedCount,
	usize,
	bool,
	ByteSize,
	u64,
	u64,
	Option<(u64, u64, u64)>,
	Vec<Option<Option<EncodedPodRow>>>,
);

fn run_snapshot(tier: &RangeTier<D>, id: &TestPartition, universe: &[EncodedKey]) -> RunSnapshot {
	let (used, next_tick, writes, stamps) = {
		let shard = tier.shard_for(id).lock();
		(
			shard.budget.used(),
			shard.next_tick,
			shard.writes,
			shard.partitions.get(id).map(|target| (target.tick, target.created, target.last_write)),
		)
	};
	(
		universe.iter().map(|at| residency(tier, id, at)).collect(),
		pinned(tier, id),
		bytes(tier, id),
		has_partition(tier, id),
		used,
		next_tick,
		writes,
		stamps,
		universe.iter().map(|at| tier.lookup(OP_A, at)).collect(),
	)
}

fn seat_run_case(case: usize, tier: &RangeTier<D>) {
	let id = partition(OP_A, CACHED);
	match case {
		0 => {
			participate(tier, id);
			for name in ["b", "d", "f"] {
				let at = key(CACHED, name.as_bytes());
				tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at, row("v"))]);
			}
		}
		1 => seat_unclaimed_holding(tier, id, &key(CACHED, b"c"), Entry::row(row("v"))),
		_ => claim(tier, OP_A, &key(CACHED, b"m"), &key(CACHED, b"z")),
	}
}

#[test]
fn a_run_of_retracts_leaves_what_retracting_each_key_in_turn_leaves() {
	let id = partition(OP_A, CACHED);
	let at = |name: &str| key(CACHED, name.as_bytes());
	let universe: Vec<EncodedKey> = ["a", "b", "c", "d", "f", "m", "n", "p"].into_iter().map(at).collect();
	let absent = |name: &str| entry_footprint(&at(name), &Entry::<EncodedPodRow>::absent());
	let held = |name: &str| entry_footprint(&at(name), &Entry::row(row("v")));
	let runs: [Vec<EncodedKey>; 3] = [
		["f", "a", "d", "c", "a"].into_iter().map(at).collect(),
		["a", "c"].into_iter().map(at).collect(),
		["c", "n", "b", "p"].into_iter().map(at).collect(),
	];

	for (case, run) in runs.iter().enumerate() {
		let one = tier();
		seat_run_case(case, &one);
		one.retract_run(id, run);

		let each = tier();
		seat_run_case(case, &each);
		for at in run {
			each.retract(OP_A, at);
		}

		assert_eq!(
			run_snapshot(&one, &id, &universe),
			run_snapshot(&each, &id, &universe),
			"case {case}: the run must leave the tier exactly as its keys retracted in turn"
		);
	}

	let covered = tier();
	seat_run_case(0, &covered);
	covered.retract_run(id, &runs[0]);
	for name in ["a", "c", "d", "f"] {
		assert_eq!(
			residency(&covered, &id, &at(name)),
			Some(Entry::Absent),
			"{name} must hold a proven absence"
		);
	}
	assert_eq!(residency(&covered, &id, &at("b")), Some(Entry::Row(row("v"))), "an untouched row must survive");
	assert_eq!(pinned(&covered, &id).total(), 5, "a repeated key in one run is still one entry");
	assert_eq!(
		bytes(&covered, &id),
		PARTITION_OVERHEAD + held("b") + absent("a") + absent("c") + absent("d") + absent("f")
	);

	let uncovered = tier();
	seat_run_case(1, &uncovered);
	uncovered.retract_run(id, &runs[1]);
	assert_eq!(residency(&uncovered, &id, &at("c")), None, "an unprovable removal must be forgotten");
	assert_eq!(pinned(&uncovered, &id).total(), 0);
	assert_eq!(bytes(&uncovered, &id), PARTITION_OVERHEAD);

	let claimed = tier();
	seat_run_case(2, &claimed);
	claimed.retract_run(id, &runs[2]);
	assert_eq!(residency(&claimed, &id, &at("c")), None, "a key before the first claimed one stores nothing");
	for name in ["n", "b", "p"] {
		assert_eq!(
			residency(&claimed, &id, &at(name)),
			Some(Entry::Absent),
			"{name} follows the claimed key that seated the partition, so it must hold an absence"
		);
	}
	assert_eq!(pinned(&claimed, &id).total(), 3);
	assert_eq!(bytes(&claimed, &id), PARTITION_OVERHEAD + absent("n") + absent("b") + absent("p"));
}

#[derive(Clone, Copy, Debug)]
enum WriteForm {
	Overwrite,
	Insert,
	MarkDeleted,
}

fn write_run(tier: &RangeTier<D>, form: WriteForm, id: TestPartition, keys: &[EncodedKey]) {
	let rows = || keys.iter().map(|at| (at.clone(), row("w"))).collect();
	match form {
		WriteForm::Overwrite => tier.overwrite_run(id, rows()),
		WriteForm::Insert => tier.insert_run(id, rows()),
		WriteForm::MarkDeleted => tier.mark_deleted_run(id, keys),
	}
}

fn seat_write_case(case: usize, tier: &RangeTier<D>) {
	match case {
		0..=2 => seat_run_case(case, tier),
		_ => {
			let id = partition(OP_A, CACHED);
			participate(tier, id);
			claim(tier, OP_A, &key(CACHED, b"d"), &key(CACHED, b"g"));
			let seated = ["b", "d", "f"].into_iter().map(|name| (key(CACHED, name.as_bytes()), row("v")));
			tier.overwrite_run(id, seated.collect());
		}
	}
}

#[test]
fn each_write_run_leaves_what_writing_each_key_in_turn_leaves() {
	let id = partition(OP_A, CACHED);
	let at = |name: &str| key(CACHED, name.as_bytes());
	let universe: Vec<EncodedKey> = ["a", "b", "c", "d", "f", "m", "n", "p"].into_iter().map(at).collect();
	let runs: [Vec<EncodedKey>; 4] = [
		["f", "a", "d", "c", "a"].into_iter().map(at).collect(),
		["a", "c"].into_iter().map(at).collect(),
		["c", "n", "b", "p"].into_iter().map(at).collect(),
		["a", "d", "c", "f"].into_iter().map(at).collect(),
	];
	let forms = [WriteForm::Overwrite, WriteForm::Insert, WriteForm::MarkDeleted];

	for (case, run) in runs.iter().enumerate() {
		for form in forms {
			let one = tier();
			seat_write_case(case, &one);
			write_run(&one, form, id, run);

			let each = tier();
			seat_write_case(case, &each);
			for at in run {
				write_run(&each, form, id, slice::from_ref(at));
			}

			assert_eq!(
				(run_snapshot(&one, &id, &universe), intervals(&one, OP_A)),
				(run_snapshot(&each, &id, &universe), intervals(&each, OP_A)),
				"case {case}, {form:?}: the run must leave the tier exactly as its keys written in turn"
			);
		}
	}

	let written = |case: usize, form: WriteForm| {
		let tier = tier();
		seat_write_case(case, &tier);
		let before = tier.retractions();
		write_run(&tier, form, id, &runs[case]);
		(tier, before)
	};
	let held = |tier: &RangeTier<D>, name: &str| residency(tier, &id, &at(name));
	let new_row = Some(Entry::Row(row("w")));
	let old_row = Some(Entry::Row(row("v")));
	let span = |start: &str, end: &str| Interval::new(Edge::Key(at(start)), Edge::Key(at(end)));

	let placed: [&[&str]; 4] = [&["f", "a", "d", "c"], &[], &["n", "b", "p"], &["a", "d", "c", "f"]];
	for form in [WriteForm::Overwrite, WriteForm::Insert] {
		for (case, names) in placed.iter().enumerate() {
			let (tier, _) = written(case, form);
			for name in *names {
				assert_eq!(
					held(&tier, name),
					new_row,
					"case {case}, {form:?}: {name} must hold the run's row"
				);
			}
		}
		let (refused, _) = written(1, form);
		assert_eq!(held(&refused, "c"), old_row, "{form:?}: a partition no claim proved must refuse the run");
		assert_eq!(held(&refused, "a"), None);
		let (claimed, _) = written(2, form);
		assert_eq!(
			held(&claimed, "c"),
			None,
			"{form:?}: a key before the claimed key that seats the partition must store nothing"
		);
	}

	let overwritten: Vec<Vec<Interval<OpaqueKey>>> =
		(0..4).map(|case| intervals(&written(case, WriteForm::Overwrite).0, OP_A)).collect();
	assert_eq!(
		overwritten,
		vec![vec![], vec![], vec![span("m", "z")], vec![span("d", "g")]],
		"an overwrite run must never claim a span"
	);

	let inserted: Vec<Vec<Interval<OpaqueKey>>> =
		(0..4).map(|case| intervals(&written(case, WriteForm::Insert).0, OP_A)).collect();
	assert_eq!(
		inserted,
		vec![
			vec![island(&at("a")), island(&at("c")), island(&at("d")), island(&at("f"))],
			vec![],
			vec![island(&at("b")), span("m", "z")],
			vec![island(&at("a")), island(&at("c")), span("d", "g")],
		],
		"an insert run must claim exactly one island per placed key no claim already covered"
	);

	let (unclaimed, before) = written(0, WriteForm::MarkDeleted);
	for name in ["f", "a", "d", "c"] {
		assert_eq!(held(&unclaimed, name), None, "{name}: an unclaimed removal must store nothing");
	}
	assert_eq!(held(&unclaimed, "b"), old_row, "a key outside the run must survive");
	assert!(unclaimed.retractions() > before, "an unclaimed removal must shrink coverage");

	let (mixed, before) = written(3, WriteForm::MarkDeleted);
	for name in ["d", "f"] {
		assert_eq!(
			held(&mixed, name),
			Some(Entry::Deleted),
			"{name}: a claimed removal must stay as a tombstone"
		);
	}
	for name in ["a", "c"] {
		assert_eq!(held(&mixed, name), None, "{name}: an unclaimed removal must store nothing");
	}
	assert_eq!(held(&mixed, "b"), old_row);
	assert_eq!(intervals(&mixed, OP_A), vec![span("d", "g")], "a claimed removal must leave its claim standing");
	assert!(mixed.retractions() > before, "the unclaimed keys of a mixed run must still shrink coverage");

	for case in [1, 2] {
		let (idle, before) = written(case, WriteForm::MarkDeleted);
		assert_eq!(
			idle.retractions(),
			before,
			"case {case}: a partition taking part in nothing must not withdraw"
		);
	}
	assert_eq!(held(&written(1, WriteForm::MarkDeleted).0, "c"), old_row);
	assert!(!has_partition(&written(2, WriteForm::MarkDeleted).0, &id));
}

#[test]
fn a_retract_the_tier_cannot_prove_drops_the_removal_instead_of_keeping_it() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	seat_unclaimed_holding(&tier, id, &at, Entry::deleted());
	assert!(!pinned(&tier, &id).has_victim(false), "the fixture must start with nothing evictable");

	tier.retract(OP_A, &at);

	assert_eq!(residency(&tier, &id, &at), None, "an unprovable removal must be forgotten, not kept");
	assert_eq!(pinned(&tier, &id).total(), 0, "and must leave the partition holding no entry");
	assert_eq!(
		tier.resident_bytes(),
		ByteSize::from_bytes(PARTITION_OVERHEAD as u64),
		"the bytes the tombstone held must go back to the budget"
	);
}

#[test]
fn a_partition_that_never_took_part_in_a_claim_is_ignored_by_every_write() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	seat_unclaimed(&tier, id);
	let before = tier.retractions();

	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("v"))]);
	tier.insert(OP_A, at.clone(), row("v"));
	tier.retract(OP_A, &at);
	tier.mark_deleted_run(TestPartition::of(OP_A, &at), &[at.clone()]);

	assert_eq!(residency(&tier, &id, &at), None);
	assert!(intervals(&tier, OP_A).is_empty());
	assert_eq!(tier.retractions(), before);
}

#[test]
fn every_write_declines_a_keyspace_that_is_never_cached() {
	let tier = tier();
	let id = partition(OP_A, UNCACHED);
	let at = key(UNCACHED, b"m");
	participate(&tier, id);
	claim(&tier, OP_A, &key(UNCACHED, b"a"), &key(UNCACHED, b"z"));
	let before = tier.retractions();

	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("v"))]);
	tier.insert(OP_A, at.clone(), row("v"));
	tier.retract(OP_A, &at);
	tier.mark_deleted_run(TestPartition::of(OP_A, &at), &[at.clone()]);

	assert_eq!(residency(&tier, &id, &at), None);
	assert_eq!(tier.retractions(), before);
}

#[test]
fn every_write_declines_a_key_too_short_to_name_a_partition() {
	let tier = tier();
	let at = EncodedKey::new(b"short");
	let before = tier.retractions();

	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("v"))]);
	tier.insert(OP_A, at.clone(), row("v"));
	tier.retract(OP_A, &at);
	tier.mark_deleted_run(TestPartition::of(OP_A, &at), &[at.clone()]);

	assert_eq!(resident_entries(&tier), 0);
	assert_eq!(tier.retractions(), before);
}

#[test]
fn an_invalidate_withdraws_the_claim_before_the_row_leaves_ram() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);
	claim(&tier, OP_A, &key(CACHED, b"a"), &key(CACHED, b"z"));
	tier.overwrite_run(TestPartition::of(OP_A, &at), vec![(at.clone(), row("v"))]);

	let fired = Arc::new(AtomicBool::new(false));
	let covered = Arc::new(AtomicBool::new(false));
	let resident = Arc::new(AtomicBool::new(false));
	{
		let (fired, covered, resident) = (fired.clone(), covered.clone(), resident.clone());
		let watching = tier.clone();
		let seen = at.clone();
		arm_write_interlock(move || {
			fired.store(true, Ordering::SeqCst);
			covered.store(covers(&watching, OP_A, &seen), Ordering::SeqCst);
			resident.store(residency(&watching, &id, &seen).is_some(), Ordering::SeqCst);
		});
	}

	tier.invalidate(OP_A, &at);

	assert!(fired.load(Ordering::SeqCst), "the seam hook never fired, so the invariant went unchecked");
	assert!(!covered.load(Ordering::SeqCst), "the claim must be withdrawn before the row leaves ram, never after");
	assert!(
		resident.load(Ordering::SeqCst),
		"the row must still be resident at that instant, or the window under test never arose"
	);
}

#[test]
fn an_invalidate_that_lands_inside_a_write_window_must_not_leave_the_key_claimed() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);
	{
		let writing = tier.clone();
		let raced = at.clone();
		arm_write_interlock(move || writing.invalidate(OP_A, &raced));
	}

	tier.insert(OP_A, at.clone(), row("v"));

	assert_eq!(residency(&tier, &id, &at), None, "the invalidate in the window must have removed the row");
	assert!(
		!covers(&tier, OP_A, &at),
		"a write republished a claim over the key an invalidate in its window removed"
	);
}

#[test]
fn a_placed_invalidation_that_lands_inside_a_write_window_must_not_leave_the_key_claimed() {
	// Without the withdrawal after the removal, the write republishes a claim over a key the commit just dropped.
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);
	{
		let writing = tier.clone();
		let raced = at.clone();
		arm_write_interlock(move || {
			let placed = writing.place_invalidations(OP_A, [raced.clone()].into_iter());
			writing.invalidate_placed(OP_A, &placed);
		});
	}

	tier.insert(OP_A, at.clone(), row("v"));

	assert_eq!(residency(&tier, &id, &at), None, "the invalidation in the window must have removed the row");
	assert!(
		!covers(&tier, OP_A, &at),
		"a write republished a claim over the key a placed invalidation in its window removed"
	);
}

#[test]
fn a_placed_invalidation_leaves_the_tier_as_one_invalidate_per_key_would() {
	// Without the same end state a commit would keep serving a cached row that a per-key invalidate drops.
	let id = partition(OP_A, CACHED);
	let dropped = [key(CACHED, b"a"), key(CACHED, b"m"), key(CACHED, b"z")];
	let kept = key(CACHED, b"q");
	let single = tier();
	let batched = tier();
	for tier in [&single, &batched] {
		participate(tier, id);
		for at in dropped.iter().chain([&kept]) {
			tier.insert(OP_A, at.clone(), row("v"));
		}
	}

	for at in &dropped {
		single.invalidate(OP_A, at);
	}
	let placed = batched.place_invalidations(OP_A, dropped.iter().cloned());
	batched.invalidate_placed(OP_A, &placed);

	assert_eq!(
		placed.len(),
		dropped.len(),
		"every cacheable key must be placed, or the comparison is held to less"
	);
	for at in &dropped {
		assert_eq!(residency(&batched, &id, at), None, "a placed key must leave the tier");
		assert_eq!(
			covers(&batched, OP_A, at),
			covers(&single, OP_A, at),
			"coverage of a dropped key must match"
		);
	}
	assert!(residency(&batched, &id, &kept).is_some(), "a key that was not placed must stay resident");
	assert_eq!(covers(&batched, OP_A, &kept), covers(&single, OP_A, &kept), "coverage of the kept key must match");
	assert_eq!(intervals(&batched, OP_A), intervals(&single, OP_A), "the claimed spans must match exactly");
}

#[test]
fn a_placed_invalidation_withdraws_every_claim_before_a_row_leaves_ram() {
	// Without the withdrawal before the removal, a reader trusts a claim over a row that is already gone.
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let first = key(CACHED, b"m");
	let second = key(CACHED, b"q");
	participate(&tier, id);
	claim(&tier, OP_A, &key(CACHED, b"a"), &key(CACHED, b"z"));
	tier.overwrite_run(id, vec![(first.clone(), row("v")), (second.clone(), row("v"))]);

	let fired = Arc::new(AtomicBool::new(false));
	let covered = Arc::new(AtomicBool::new(false));
	let resident = Arc::new(AtomicBool::new(false));
	{
		let (fired, covered, resident) = (fired.clone(), covered.clone(), resident.clone());
		let watching = tier.clone();
		let seen = [first.clone(), second.clone()];
		arm_write_interlock(move || {
			fired.store(true, Ordering::SeqCst);
			covered.store(seen.iter().any(|at| covers(&watching, OP_A, at)), Ordering::SeqCst);
			resident.store(seen.iter().all(|at| residency(&watching, &id, at).is_some()), Ordering::SeqCst);
		});
	}

	let placed = tier.place_invalidations(OP_A, [first.clone(), second.clone()].into_iter());
	tier.invalidate_placed(OP_A, &placed);

	assert!(fired.load(Ordering::SeqCst), "the seam hook never fired, so the invariant went unchecked");
	assert!(!covered.load(Ordering::SeqCst), "every key must be withdrawn before its row leaves ram");
	assert!(
		resident.load(Ordering::SeqCst),
		"every row must still be resident at that instant, or the window under test never arose"
	);
	assert_eq!(residency(&tier, &id, &first), None, "a placed key must leave the tier");
	assert_eq!(residency(&tier, &id, &second), None, "a placed key must leave the tier");
}

#[test]
fn a_claim_published_inside_a_placed_invalidation_must_not_outlive_it() {
	// Without the withdrawal after the removal, a claim published in the window covers a key that has no row.
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	participate(&tier, id);
	tier.insert(OP_A, at.clone(), row("v"));
	{
		let claiming = tier.clone();
		arm_write_interlock(move || claim(&claiming, OP_A, &key(CACHED, b"a"), &key(CACHED, b"z")));
	}

	let placed = tier.place_invalidations(OP_A, [at.clone()].into_iter());
	tier.invalidate_placed(OP_A, &placed);

	assert_eq!(residency(&tier, &id, &at), None, "the placed key must have left the tier");
	assert!(covers(&tier, OP_A, &key(CACHED, b"b")), "the claim in the window never landed, so nothing was tested");
	assert!(!covers(&tier, OP_A, &at), "a claim published inside the invalidation still covers the dropped key");
}

#[test]
fn a_write_publishes_nothing_when_a_withdrawal_lands_between_its_row_and_its_claim() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let at = key(CACHED, b"m");
	let elsewhere = key(CACHED, b"z");
	participate(&tier, id);
	{
		let writing = tier.clone();
		let raced = elsewhere.clone();
		arm_write_interlock(move || writing.invalidate(OP_A, &raced));
	}

	tier.insert(OP_A, at.clone(), row("v"));

	assert!(residency(&tier, &id, &at).is_some(), "the row itself must survive, only the claim is refused");
	assert!(
		!covers(&tier, OP_A, &at),
		"a claim published across a withdrawal reinstates a span the withdrawal took back"
	);
}

#[test]
fn a_partition_emptied_by_an_invalidate_leaves_no_claim_behind() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let first = key(CACHED, b"m");
	let second = key(CACHED, b"n");
	participate(&tier, id);
	tier.insert(OP_A, first.clone(), row("v"));
	tier.insert(OP_A, second.clone(), row("v"));
	assert!(covers(&tier, OP_A, &first) && covers(&tier, OP_A, &second));

	tier.invalidate(OP_A, &first);
	tier.invalidate(OP_A, &second);

	assert!(intervals(&tier, OP_A).is_empty(), "a partition with no rows left must hold no claim");
	assert!(!covers(&tier, OP_A, &first), "the emptied span must fall through, never answer proven absent");
	assert!(!covers(&tier, OP_A, &second));
}

#[test]
fn a_run_of_inserts_publishes_no_claim_when_a_withdrawal_lands_between_its_rows_and_its_claims() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let first = key(CACHED, b"m");
	let second = key(CACHED, b"n");
	let elsewhere = key(CACHED, b"z");
	participate(&tier, id);
	{
		let writing = tier.clone();
		let raced = elsewhere.clone();
		arm_write_interlock(move || writing.invalidate(OP_A, &raced));
	}

	tier.insert_run(id, vec![(first.clone(), row("v")), (second.clone(), row("v"))]);

	assert!(residency(&tier, &id, &first).is_some(), "the rows must survive, only the claims are refused");
	assert!(residency(&tier, &id, &second).is_some());
	assert!(!covers(&tier, OP_A, &first), "a claim published across a withdrawal reinstates a retracted span");
	assert!(!covers(&tier, OP_A, &second), "a claim published across a withdrawal reinstates a retracted span");
}

#[test]
fn a_run_of_inserts_never_claims_a_key_an_invalidate_removed_inside_its_window() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let first = key(CACHED, b"m");
	let second = key(CACHED, b"n");
	participate(&tier, id);
	{
		let writing = tier.clone();
		let raced = second.clone();
		arm_write_interlock(move || writing.invalidate(OP_A, &raced));
	}

	tier.insert_run(id, vec![(first.clone(), row("v")), (second.clone(), row("v"))]);

	assert_eq!(residency(&tier, &id, &second), None, "the invalidate in the window must have removed the row");
	assert!(
		!covers(&tier, OP_A, &second),
		"a run republished a claim over the key an invalidate in its window removed"
	);
}

#[test]
fn a_run_of_removals_withdraws_each_unclaimed_key_before_its_entry_leaves_ram() {
	let tier = tier();
	let id = partition(OP_A, CACHED);
	let first = key(CACHED, b"m");
	let second = key(CACHED, b"n");
	participate(&tier, id);
	claim(&tier, OP_A, &key(CACHED, b"a"), &key(CACHED, b"c"));
	tier.overwrite_run(id, vec![(first.clone(), row("v")), (second.clone(), row("v"))]);

	let fired = Arc::new(AtomicBool::new(false));
	let covered = Arc::new(AtomicBool::new(false));
	let resident = Arc::new(AtomicBool::new(false));
	{
		let (fired, covered, resident) = (fired.clone(), covered.clone(), resident.clone());
		let watching = tier.clone();
		let seen = [first.clone(), second.clone()];
		arm_write_interlock(move || {
			fired.store(true, Ordering::SeqCst);
			covered.store(seen.iter().any(|at| covers(&watching, OP_A, at)), Ordering::SeqCst);
			resident.store(seen.iter().all(|at| residency(&watching, &id, at).is_some()), Ordering::SeqCst);
		});
	}

	tier.mark_deleted_run(id, &[first.clone(), second.clone()]);

	assert!(fired.load(Ordering::SeqCst), "the seam hook never fired, so the invariant went unchecked");
	assert!(!covered.load(Ordering::SeqCst), "every key must be withdrawn before its entry leaves ram");
	assert!(
		resident.load(Ordering::SeqCst),
		"every entry must still be resident at that instant, or the window under test never arose"
	);
	assert_eq!(residency(&tier, &id, &first), None, "an unclaimed removal must leave nothing behind");
	assert_eq!(residency(&tier, &id, &second), None);
}

thread_local! {
	static WRITE_INTERLOCK: RefCell<Option<Box<dyn Fn()>>> = const { RefCell::new(None) };
}

fn arm_write_interlock(hook: impl Fn() + 'static) {
	WRITE_INTERLOCK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

pub(crate) fn write_interlock() {
	let hook = WRITE_INTERLOCK.with(|slot| slot.borrow_mut().take());
	if let Some(hook) = hook {
		hook();
	}
}

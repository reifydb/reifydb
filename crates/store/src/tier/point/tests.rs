// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{KeyspaceId, OperatorStateKey, group::GroupId, range::KEYSPACE_INNER_PREFIX_LEN},
	metrics::heap::HeapSize,
};
use reifydb_value::{byte_size::ByteSize, util::hash::Hash128};

use crate::tier::point::{
	PointBucketMetrics, PointConfig, PointTier, entry_overhead,
	tests::{ChainingDomain as C, TestDomain as D},
};

const CACHED: KeyspaceId = KeyspaceId::JOIN_LEFT;

const OP_A: OperatorId = OperatorId(1);
const OP_B: OperatorId = OperatorId(2);

const ENTRY_OVERHEAD: usize = entry_overhead::<TestDomain>();

fn group_a() -> GroupId {
	GroupId::hashed(Hash128(10))
}

fn group_b() -> GroupId {
	GroupId::hashed(Hash128(11))
}

fn sharded(limit: u64, shards: usize) -> PointTier<D> {
	PointTier::<D>::new(PointConfig {
		shard_bytes: Some(ByteSize::from_bytes(limit)),
		shards,
	})
	.expect("a tier with a byte budget must be constructed")
}

fn tier(limit: u64) -> PointTier<D> {
	sharded(limit, 1)
}

fn roomy() -> PointTier<D> {
	tier(ByteSize::from_mib(1).as_bytes())
}

fn key(group: GroupId, keyspace: KeyspaceId, suffix: &[u8]) -> EncodedKey {
	OperatorStateKey::inner_encoded(group, keyspace, suffix).into_encoded()
}

fn row(body: &str) -> EncodedPodRow {
	EncodedPodRow::new(body.as_bytes())
}

fn body(entry: &EncodedPodRow) -> String {
	String::from_utf8(entry.body().to_vec()).expect("test bodies are utf8")
}

fn fill(tier: &PointTier<D>, operator: OperatorId, key: EncodedKey, row: EncodedPodRow) {
	tier.overwrite(operator, vec![(key, row)]);
}

fn footprint(key: &EncodedKey, row: &EncodedPodRow) -> usize {
	ENTRY_OVERHEAD + key.heap_size() + row.len()
}

fn keyspace_row(tier: &PointTier<D>, keyspace: KeyspaceId) -> PointBucketMetrics<D> {
	tier.bucket_metrics()
		.into_iter()
		.find(|row| row.bucket == keyspace)
		.unwrap_or_else(|| panic!("keyspace {} must be reported", keyspace.name()))
}

#[test]
fn a_remembered_row_is_served_back() {
	let tier = roomy();
	let k = key(group_a(), CACHED, b"a");

	assert!(tier.get(OP_A, &k).is_none(), "a key nothing remembered must report unknown so the read falls through");

	tier.overwrite(OP_A, vec![(k.clone(), row("v"))]);

	let served = tier.get(OP_A, &k).expect("the tier knows the key it was just told about");
	assert_eq!(body(&served), "v", "the tier must hand back the row it was given, not a stale or empty one");
}

#[test]
fn invalidate_drops_only_the_named_key() {
	let tier = roomy();
	let dropped = key(group_a(), CACHED, b"x");
	let sibling = key(group_a(), CACHED, b"y");
	tier.overwrite(OP_A, vec![(dropped.clone(), row("x"))]);
	tier.overwrite(OP_A, vec![(sibling.clone(), row("y"))]);
	assert_eq!(tier.entries(), 2, "both keys must be resident, or sibling survival is not under test");

	tier.invalidate(OP_A, &[dropped.clone()]);

	assert_eq!(tier.get(OP_A, &dropped), None, "an invalidated key must go unknown, never stay as a stale row");
	let served = tier.get(OP_A, &sibling).expect("the sibling sharing the group and keyspace must survive");
	assert_eq!(body(&served), "y", "invalidating one key must not disturb another key's row");
	assert_eq!(tier.entries(), 1);
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes(), "the drop must release exactly the dropped bytes");
}

#[test]
fn invalidate_operator_spares_other_operators() {
	let tier = roomy();
	let k = key(group_a(), CACHED, b"k");
	tier.overwrite(OP_A, vec![(k.clone(), row("a"))]);
	tier.overwrite(OP_B, vec![(k.clone(), row("b"))]);
	assert_eq!(tier.entries(), 2, "the same inner key under two operators must occupy two entries");

	tier.invalidate_dimensions_where(|candidate| *candidate == OP_A);

	assert_eq!(tier.get(OP_A, &k), None, "a dropped operator must leave no cached state behind");
	let survivor = tier.get(OP_B, &k).expect("another operator's identical key must survive");
	assert_eq!(body(&survivor), "b", "operator scoping must be by entry, not by key bytes");
	assert_eq!(tier.entries(), 1);
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes(), "dropping an operator must release exactly its bytes");
	assert!(tier.index_is_consistent(), "the rebuilt index must address the surviving slots");
}

#[test]
fn filling_past_the_budget_evicts_entries_and_releases_their_bytes() {
	let sample_key = key(group_a(), CACHED, b"a");
	let sample_row = row("v");
	let per_entry = footprint(&sample_key, &sample_row) as u64;
	let tier = tier(per_entry * 2);

	for group in [group_a(), group_b()] {
		fill(&tier, OP_A, key(group, CACHED, b"a"), sample_row.clone());
	}
	assert_eq!(tier.entries(), 2, "two entries fit exactly, so nothing may be evicted yet");
	assert_eq!(tier.evictions(), 0);
	assert_eq!(tier.resident_bytes().as_bytes(), per_entry * 2);

	fill(&tier, OP_A, key(GroupId::hashed(Hash128(12)), CACHED, b"a"), sample_row.clone());

	assert_eq!(tier.evictions(), 1, "the third entry must push exactly one victim out, not the whole shard");
	assert_eq!(tier.entries(), 2);
	assert!(
		tier.resident_bytes().as_bytes() <= per_entry * 2,
		"eviction must bring used bytes back under the limit, or the budget stops bounding anything"
	);
	assert_eq!(
		tier.resident_bytes(),
		tier.tallied_bytes(),
		"the budget must equal the sum of the surviving entries, or eviction released the wrong amount"
	);
	assert_eq!(
		tier.get(OP_A, &key(group_a(), CACHED, b"a")),
		None,
		"the least recently touched entry must be the victim"
	);
	assert!(
		tier.get(OP_A, &key(GroupId::hashed(Hash128(12)), CACHED, b"a")).is_some(),
		"the entry that triggered eviction must not evict itself while older entries remain"
	);
}

#[test]
fn charge_and_release_balance_across_the_entry_life() {
	let sample_key = key(group_a(), CACHED, b"a");
	let sample_row = row("v");
	let per_entry = footprint(&sample_key, &sample_row) as u64;
	let tier = tier(per_entry * 2);
	let balanced = |stage: &str| {
		assert_eq!(
			tier.resident_bytes(),
			tier.tallied_bytes(),
			"after {stage} the budget and the per-entry tally must agree"
		);
	};

	fill(&tier, OP_A, sample_key.clone(), sample_row.clone());
	assert_eq!(tier.resident_bytes().as_bytes(), per_entry);
	balanced("insert");

	tier.invalidate(OP_A, &[sample_key.clone()]);
	assert_eq!(tier.resident_bytes(), ByteSize::ZERO, "invalidating the last entry must release its bytes");
	balanced("invalidate");

	fill(&tier, OP_A, sample_key.clone(), sample_row.clone());
	balanced("re-insert");

	fill(&tier, OP_A, sample_key.clone(), row("a much longer row body"));
	balanced("overwrite with a larger row");
	fill(&tier, OP_A, sample_key.clone(), sample_row.clone());
	assert_eq!(tier.resident_bytes().as_bytes(), per_entry, "shrinking an entry must release the difference");
	balanced("overwrite with a smaller row");

	for group in [group_b(), GroupId::hashed(Hash128(12)), GroupId::hashed(Hash128(13))] {
		fill(&tier, OP_A, key(group, CACHED, b"a"), sample_row.clone());
	}
	assert!(tier.evictions() > 0, "the fixture must actually reach eviction, or the stage below proves nothing");
	balanced("evict");
}

#[test]
fn a_long_key_charges_its_heap_bytes() {
	let tier = roomy();
	let short = key(group_a(), CACHED, b"a");
	let long = key(group_a(), CACHED, &[7u8; 64]);
	assert_eq!(short.heap_size(), 0, "the short fixture must stay inline, or the comparison below is meaningless");
	assert!(long.heap_size() > 0, "the long fixture must spill to the heap, or nothing tests heap accounting");

	tier.overwrite(OP_A, vec![(short.clone(), row("v"))]);
	let after_short = tier.resident_bytes().as_bytes();
	tier.overwrite(OP_A, vec![(long.clone(), row("v"))]);

	assert_eq!(
		tier.resident_bytes().as_bytes() - after_short,
		(ENTRY_OVERHEAD + long.heap_size() + 1) as u64,
		"a heap allocated key must be charged for its allocation"
	);
	tier.invalidate(OP_A, &[short.clone()]);
	tier.invalidate(OP_A, &[long.clone()]);
	assert_eq!(
		tier.resident_bytes(),
		ByteSize::ZERO,
		"invalidating both keys must release the heap bytes it charged"
	);
}

#[test]
fn repeated_reads_of_one_remembered_key_cost_one_miss() {
	let tier = roomy();
	let k = key(group_a(), CACHED, b"a");

	assert_eq!(tier.get(OP_A, &k), None);
	fill(&tier, OP_A, k.clone(), row("v"));
	for _ in 0..16 {
		assert!(tier.get(OP_A, &k).is_some(), "every read after the first must be served from the tier");
	}

	assert_eq!(tier.misses(), 1, "many reads of one immutable row must cost exactly one store read");
	assert_eq!(tier.hits(), 16);
}

#[test]
fn a_key_too_short_to_carry_a_keyspace_is_declined_not_cached() {
	let tier = roomy();

	for bytes in [vec![], vec![0u8], vec![0u8; 8], vec![0u8; 16]] {
		let short = EncodedKey::new(&bytes);
		assert_eq!(keyspace_of(&short), None, "a {} byte key cannot carry a keyspace", bytes.len());

		tier.overwrite(OP_A, vec![(short.clone(), row("v"))]);
		assert_eq!(tier.get(OP_A, &short), None, "a declined key must never be served back");
		tier.invalidate(OP_A, &[short.clone()]);
	}

	assert_eq!(tier.entries(), 0, "declining must mean not caching, not caching under a wrong keyspace");
	assert_eq!(tier.resident_bytes(), ByteSize::ZERO, "a declined key must not be charged");
	assert_eq!(tier.hits(), 0);
	assert_eq!(tier.misses(), 0, "an undecodable key is not attributable to a keyspace, so it counts as neither");

	let shortest_valid = key(group_a(), CACHED, b"");
	assert_eq!(
		shortest_valid.len(),
		KEYSPACE_INNER_PREFIX_LEN,
		"group plus keyspace with an empty suffix is the shortest valid key"
	);
	assert!(keyspace_of(&shortest_valid).is_some(), "the shortest valid key must not be declined");
}

#[test]
fn a_published_fill_evicts_to_capacity() {
	let sample_key = key(group_a(), CACHED, b"a");
	let sample_row = row("v");
	let per_entry = footprint(&sample_key, &sample_row) as u64;
	let tier = tier(per_entry * 2);

	for group in [group_a(), group_b(), GroupId::hashed(Hash128(12))] {
		let k = key(group, CACHED, b"a");
		tier.overwrite(OP_A, vec![(k, sample_row.clone())]);
	}

	assert_eq!(tier.evictions(), 1, "the third published fill must push exactly one victim out");
	assert_eq!(tier.entries(), 2);
	assert!(tier.resident_bytes().as_bytes() <= per_entry * 2, "eviction must bring used bytes back under");
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes());
}

#[test]
fn a_tier_without_a_byte_budget_is_not_constructed() {
	assert!(PointTier::<D>::new(PointConfig {
		shard_bytes: None,
		shards: 16,
	})
	.is_none());
	assert!(PointTier::<D>::new(PointConfig::testing()).is_some());
	assert_eq!(PointConfig::testing().shards, 16);
	assert_eq!(PointConfig::testing().shard_bytes, Some(ByteSize::from_mib(4)));
}

#[test]
fn every_shard_is_reachable_and_carries_the_configured_per_shard_budget() {
	let tier = sharded(ByteSize::from_mib(64).as_bytes(), 4);

	let metrics = tier.shard_metrics();
	assert_eq!(metrics.len(), 4);
	for (index, shard) in metrics.iter().enumerate() {
		assert_eq!(shard.shard, index);
		assert_eq!(
			shard.limit,
			ByteSize::from_mib(64),
			"each shard must carry the full configured per-shard budget"
		);
	}

	for group in 1..=64u128 {
		tier.overwrite(OP_A, vec![(key(GroupId::hashed(Hash128(group)), CACHED, b"a"), row("v"))]);
	}
	assert_eq!(tier.entries(), 64);
	assert!(
		tier.shard_metrics().iter().all(|shard| shard.entries > 0),
		"64 entries must reach all 4 shards, or the shard hash ignores part of the key"
	);
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes());
}

#[test]
fn keyspace_counters_are_charged_to_the_keyspace_that_was_read() {
	let tier = roomy();
	let accumulator = key(group_a(), CACHED, b"a");
	let emit = key(group_a(), KeyspaceId::EMIT, b"a");

	assert!(tier.get(OP_A, &accumulator).is_none());
	fill(&tier, OP_A, accumulator.clone(), row("v"));
	assert!(tier.get(OP_A, &accumulator).is_some());
	assert!(tier.get(OP_A, &emit).is_none());

	let reported = tier.bucket_metrics();
	assert_eq!(reported.len(), 2, "only the two keyspaces that were touched may be reported");

	let accumulator = keyspace_row(&tier, CACHED);
	assert_eq!(accumulator.counters.hits, 1);
	assert_eq!(accumulator.counters.misses, 1);
	assert_eq!(accumulator.entries, 1);

	let emit = keyspace_row(&tier, KeyspaceId::EMIT);
	assert_eq!(emit.counters.hits, 0, "a miss in one keyspace must not borrow the other keyspace's hit");
	assert_eq!(emit.counters.misses, 1);
	assert_eq!(emit.entries, 0, "a keyspace with no resident entry is still reported once a counter moved");

	assert_eq!(tier.metrics().hits, 1, "the per shard aggregate must survive alongside the keyspace table");
	assert_eq!(tier.metrics().misses, 2);
}

#[test]
fn resident_state_is_grouped_by_keyspace_and_sums_to_the_tier_total() {
	let tier = roomy();
	let sample_key = key(group_a(), CACHED, b"a");
	let sample_row = row("v");
	let per_entry = footprint(&sample_key, &sample_row) as u64;

	for group in [group_a(), group_b()] {
		fill(&tier, OP_A, key(group, CACHED, b"a"), sample_row.clone());
	}
	let emit_key = key(group_a(), KeyspaceId::EMIT, b"a");
	fill(&tier, OP_A, emit_key.clone(), sample_row.clone());

	let accumulator = keyspace_row(&tier, CACHED);
	assert_eq!(accumulator.entries, 2);
	assert_eq!(accumulator.used, ByteSize::from_bytes(per_entry * 2));

	let emit = keyspace_row(&tier, KeyspaceId::EMIT);
	assert_eq!(emit.entries, 1);
	assert_eq!(emit.used, ByteSize::from_bytes(per_entry));

	let total: u64 = tier.bucket_metrics().iter().map(|row| row.used.as_bytes()).sum();
	assert_eq!(ByteSize::from_bytes(total), tier.tallied_bytes(), "every resident byte belongs to one keyspace");
	assert_eq!(tier.bucket_metrics().iter().map(|row| row.entries).sum::<usize>(), tier.entries());
}

#[test]
fn keyspace_counters_are_summed_across_every_shard() {
	let tier = sharded(ByteSize::from_mib(64).as_bytes(), 4);

	for group in 1..=64u128 {
		tier.overwrite(
			OP_A,
			vec![(key(GroupId::hashed(Hash128(group)), KeyspaceId::SOURCE_WATERMARK, b"a"), row("v"))],
		);
	}
	for group in 1..=64u128 {
		assert!(tier
			.get(OP_A, &key(GroupId::hashed(Hash128(group)), KeyspaceId::SOURCE_WATERMARK, b"a"))
			.is_some());
	}

	assert!(
		tier.shard_metrics().iter().filter(|shard| shard.counters.hits > 0).count() > 1,
		"the fixture must spread hits over more than one shard, or summation is not under test"
	);

	let reported = tier.bucket_metrics();
	assert_eq!(reported.len(), 1, "one keyspace spread over four shards must collapse to a single row");
	assert_eq!(reported[0].bucket, KeyspaceId::SOURCE_WATERMARK);
	assert_eq!(reported[0].counters.hits, 64);
	assert_eq!(reported[0].entries, 64);
}

#[test]
fn an_eviction_is_charged_to_the_evicted_entry_keyspace() {
	let sample_key = key(group_a(), CACHED, b"a");
	let sample_row = row("v");
	let per_entry = footprint(&sample_key, &sample_row) as u64;
	let tier = tier(per_entry);

	fill(&tier, OP_A, key(group_a(), CACHED, b"a"), sample_row.clone());
	fill(&tier, OP_A, key(group_a(), KeyspaceId::EMIT, b"a"), sample_row.clone());

	assert_eq!(tier.evictions(), 1, "the fixture must actually evict, or the attribution below proves nothing");

	let accumulator = keyspace_row(&tier, CACHED);
	assert_eq!(accumulator.counters.evictions, 1);
	assert_eq!(accumulator.entries, 0, "the evicted entry must be gone from its keyspace's resident state");

	let emit = keyspace_row(&tier, KeyspaceId::EMIT);
	assert_eq!(emit.counters.evictions, 0, "the survivor must not be charged for the victim's eviction");
	assert_eq!(emit.entries, 1);
}

#[test]
fn a_tier_that_was_never_read_reports_no_keyspace_rows() {
	let tier = roomy();
	assert!(tier.bucket_metrics().is_empty(), "an untouched tier must not surface its 256 empty buckets");

	let resident = key(group_a(), KeyspaceId::JOIN_LEFT, b"a");
	let charged = footprint(&resident, &row("v")) as u64;
	tier.overwrite(OP_A, vec![(resident.clone(), row("v"))]);
	assert_eq!(tier.bucket_metrics().len(), 1, "the keyspace that was written must be the only one reported");
	assert_eq!(tier.bucket_metrics()[0].bucket, KeyspaceId::JOIN_LEFT);
	assert_eq!(
		tier.bucket_metrics()[0].entries,
		1,
		"the row must carry the keyspace's residency, not only its counters"
	);
	assert_eq!(tier.bucket_metrics()[0].used, ByteSize::from_bytes(charged));
	assert_eq!(tier.bucket_metrics()[0].counters.hits, 0);
	assert_eq!(tier.bucket_metrics()[0].counters.misses, 0);

	assert!(tier.get(OP_A, &resident).is_some());
	tier.invalidate(OP_A, &[resident.clone()]);
	assert_eq!(tier.bucket_metrics().len(), 1, "invalidating drops resident state but not the counters");
	assert_eq!(tier.bucket_metrics()[0].entries, 0, "and the residency it reports must go with the state");
	assert_eq!(tier.bucket_metrics()[0].counters.hits, 1, "the hit taken before the invalidate must survive it");
}

#[test]
fn an_overwrite_publishes_the_row_instead_of_dropping_the_entry() {
	let tier = roomy();
	let k = key(group_a(), KeyspaceId::NODE_COUNTER, b"a");

	tier.overwrite(OP_A, vec![(k.clone(), row("v1"))]);
	assert_eq!(body(&tier.get(OP_A, &k).expect("an overwritten key must be known")), "v1");

	tier.overwrite(OP_A, vec![(k.clone(), row("v2"))]);
	assert_eq!(body(&tier.get(OP_A, &k).expect("the key stays known across overwrites")), "v2");
	assert_eq!(tier.metrics().misses, 0, "every read here was answerable from the tier");
	assert_eq!(tier.entries(), 1, "an overwrite must reuse the entry, not add a second one for the same key");
}

#[test]
fn one_keyspaces_entries_spread_across_shards() {
	let tier = sharded(ByteSize::from_mib(1).as_bytes(), 16);
	for index in 0..512 {
		let k = key(GroupId::ROOT, CACHED, format!("g{index}").as_bytes());
		tier.overwrite(OP_A, vec![(k, row("v"))]);
	}

	assert_eq!(tier.entries(), 512, "the fixture must fit without eviction, or the spread is not what is measured");
	assert!(
		tier.occupied_shards() > 8,
		"one group's keys in one keyspace must land on many shards, not collapse onto a single one"
	);
	let busiest = tier.shard_metrics().iter().map(|shard| shard.entries).max().expect("shards must be reported");
	assert!(busiest < 512, "no single shard may hold every key, or the whole tier serialises behind one mutex");
}

#[test]
fn eviction_removes_one_entry_not_every_key_sharing_a_group() {
	let sample_key = key(group_a(), CACHED, b"k0");
	let sample_row = row("v");
	let per_entry = footprint(&sample_key, &sample_row) as u64;
	let tier = tier(per_entry * 3);

	for index in 0..4 {
		let k = key(group_a(), CACHED, format!("k{index}").as_bytes());
		fill(&tier, OP_A, k, sample_row.clone());
	}

	assert_eq!(tier.evictions(), 1, "exactly one entry may go, not every key that shared the group");
	assert_eq!(tier.entries(), 3, "three of the four keys must survive their neighbour's eviction");
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes());

	let survivors = (0..4)
		.filter(|index| tier.get(OP_A, &key(group_a(), CACHED, format!("k{index}").as_bytes())).is_some())
		.count();
	assert_eq!(survivors, 3, "every surviving entry must still be readable, not just counted");
}

#[test]
fn the_index_stays_consistent_with_the_slab() {
	let sample_key = key(group_a(), CACHED, b"k0");
	let sample_row = row("v");
	let per_entry = footprint(&sample_key, &sample_row) as u64;
	let tier = tier(per_entry * 4);

	for index in 0..4 {
		fill(&tier, OP_A, key(group_a(), CACHED, format!("k{index}").as_bytes()), sample_row.clone());
	}
	assert!(tier.index_is_consistent(), "insert must leave every index entry addressing its own slot");

	tier.overwrite(OP_A, vec![(key(group_a(), CACHED, b"k1"), row("replaced"))]);
	assert!(tier.index_is_consistent(), "an overwrite must reuse the slot, not orphan it");

	tier.invalidate(OP_A, &[key(group_a(), CACHED, b"k0").clone()]);
	assert!(tier.index_is_consistent(), "a removal must repair the index entry of the slot swapped into the hole");
	assert_eq!(
		body(&tier.get(OP_A, &key(group_a(), CACHED, b"k1")).expect("k1 must survive")),
		"replaced",
		"the swapped slot must still answer under its own key"
	);

	for index in 4..12 {
		fill(&tier, OP_A, key(group_a(), CACHED, format!("k{index}").as_bytes()), sample_row.clone());
	}
	assert!(tier.evictions() > 0, "the fixture must actually evict, or the check below repeats the insert case");
	assert!(tier.index_is_consistent(), "eviction must repair the index the same way an invalidate does");

	tier.overwrite(OP_B, vec![(key(group_a(), CACHED, b"other"), row("b"))]);
	tier.invalidate_dimensions_where(|candidate| *candidate == OP_A);
	assert!(tier.index_is_consistent(), "the index rebuilt after an operator drop must address the survivors");
	assert_eq!(tier.entries(), 1, "only the other operator's entry may remain");
}

#[test]
fn a_refused_supersede_leaves_the_row_and_its_accounting_alone() {
	let tier = PointTier::<C>::new(PointConfig {
		shard_bytes: Some(ByteSize::from_mib(1)),
		shards: 1,
	})
	.expect("a tier with a byte budget must be constructed");
	let k = key(group_a(), CACHED, b"a");

	tier.overwrite(OP_A, vec![(k.clone(), row("resident"))]);
	let charged = tier.resident_bytes();
	let entries = tier.entries();

	tier.overwrite(OP_A, vec![(k.clone(), row("no"))]);

	let served = tier.get(OP_A, &k).expect("a refusal must not evict the key it declined to replace");
	assert_eq!(body(&served), "resident", "the refused row replaced the resident one, so a downgrade won");
	assert_eq!(tier.entries(), entries, "the refusal seated a second entry for a key that already had one");
	assert_eq!(charged, tier.resident_bytes(), "the refusal moved the budget for a row it never took");
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes(), "the budget drifted from the bytes the tier holds");
}

#[test]
fn an_accepted_supersede_recharges_from_the_merged_row() {
	let tier = PointTier::<C>::new(PointConfig {
		shard_bytes: Some(ByteSize::from_mib(1)),
		shards: 1,
	})
	.expect("a tier with a byte budget must be constructed");
	let k = key(group_a(), CACHED, b"a");

	tier.overwrite(OP_A, vec![(k.clone(), row("ab"))]);
	tier.overwrite(OP_A, vec![(k.clone(), row("abcdefgh"))]);

	let served = tier.get(OP_A, &k).expect("an accepted supersede must leave the key resident");
	assert_eq!(body(&served), "abcdefghab", "the merge dropped what the domain chose to keep");
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes(), "the budget drifted from the bytes the tier holds");
}

#[test]
fn a_key_read_every_round_survives_eviction_past_the_sample_threshold() {
	let sample_key = key(group_a(), CACHED, b"k0");
	let sample_row = row("v");
	let per_entry = footprint(&sample_key, &sample_row) as u64;
	let resident = 40;
	let tier = tier(per_entry * resident);

	let hot = key(group_a(), CACHED, b"hot");
	fill(&tier, OP_A, hot.clone(), sample_row.clone());
	for index in 0..resident - 1 {
		fill(&tier, OP_A, key(group_a(), CACHED, format!("c{index}").as_bytes()), sample_row.clone());
	}
	assert_eq!(tier.entries(), resident as usize, "the fixture must fill the budget exactly before it evicts");
	assert_eq!(tier.evictions(), 0);

	for index in 0..200 {
		assert!(tier.get(OP_A, &hot).is_some(), "the hot key must be readable on round {index}");
		fill(&tier, OP_A, key(group_a(), CACHED, format!("n{index}").as_bytes()), sample_row.clone());
	}

	assert!(
		tier.evictions() >= 200,
		"each round past the budget must evict, or the fixture never exercised the sampled branch"
	);
	assert!(
		tier.get(OP_A, &hot).is_some(),
		"the key touched every round is the hottest in the shard and must outlive 200 evictions"
	);
	assert_eq!(tier.entries(), resident as usize, "the budget must hold the resident count flat across the run");
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes(), "the budget drifted from the bytes the tier holds");
}

#[test]
fn a_batched_overwrite_places_every_row_across_every_shard() {
	let tier = sharded(ByteSize::from_mib(1).as_bytes(), 8);
	let rows: Vec<(EncodedKey, EncodedPodRow)> = (0..200u32)
		.map(|index| (key(group_a(), CACHED, &index.to_be_bytes()), row(&index.to_string())))
		.collect();

	tier.overwrite(OP_A, rows.clone());

	assert_eq!(tier.entries(), 200, "every row of the batch must be resident");
	for (key, row) in &rows {
		let served = tier.get(OP_A, key).expect("every batched row must be served back");
		assert_eq!(body(&served), body(row));
	}
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes());
}

#[test]
fn a_batched_invalidate_drops_exactly_the_named_keys_across_every_shard() {
	let tier = sharded(ByteSize::from_mib(1).as_bytes(), 8);
	let keys: Vec<EncodedKey> = (0..200u32).map(|index| key(group_a(), CACHED, &index.to_be_bytes())).collect();
	tier.overwrite(OP_A, keys.iter().map(|key| (key.clone(), row("v"))).collect());
	let dropped: Vec<EncodedKey> = keys.iter().step_by(2).cloned().collect();
	let kept: Vec<EncodedKey> = keys.iter().skip(1).step_by(2).cloned().collect();

	tier.invalidate(OP_A, &dropped);

	assert!(dropped.iter().all(|key| tier.get(OP_A, key).is_none()), "every named key must go unknown");
	assert!(kept.iter().all(|key| tier.get(OP_A, key).is_some()), "no unnamed key may be dropped");
	assert_eq!(tier.entries(), kept.len());
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes());
}

#[test]
fn a_batched_overwrite_longer_than_one_hold_places_every_row_of_a_shard() {
	let tier = sharded(ByteSize::from_mib(4).as_bytes(), 1);
	let rows: Vec<(EncodedKey, EncodedPodRow)> = (0..1000u32)
		.map(|index| (key(group_a(), CACHED, &index.to_be_bytes()), row(&index.to_string())))
		.collect();

	tier.overwrite(OP_A, rows.clone());

	assert_eq!(tier.entries(), 1000, "every row of a batch spanning several holds must be resident");
	assert!(rows.iter().all(|(key, row)| tier.get(OP_A, key).is_some_and(|served| body(&served) == body(row))));
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes());
}

#[test]
fn a_batched_invalidate_longer_than_one_hold_drops_every_named_key_of_a_shard() {
	// Without resuming at the next key after a lock hand-off, a batch past one hold leaves named keys cached.
	let tier = sharded(ByteSize::from_mib(4).as_bytes(), 1);
	let keys: Vec<EncodedKey> = (0..1000u32).map(|index| key(group_a(), CACHED, &index.to_be_bytes())).collect();
	tier.overwrite(OP_A, keys.iter().map(|key| (key.clone(), row("v"))).collect());
	let dropped: Vec<EncodedKey> = keys.iter().take(900).cloned().collect();

	tier.invalidate(OP_A, &dropped);

	assert!(dropped.iter().all(|key| tier.get(OP_A, key).is_none()), "every named key must go unknown");
	assert!(keys.iter().skip(900).all(|key| tier.get(OP_A, key).is_some()), "no unnamed key may be dropped");
	assert_eq!(tier.entries(), 100);
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes());
}

use std::borrow::Cow;

use reifydb_codec::key::encode_u8;
use reifydb_core::key::typed::OpaqueKey;

use crate::tier::point::PointDomain;

#[derive(Clone, Copy, Debug)]
pub(crate) struct TestDomain;

fn keyspace_of(key: &EncodedKey) -> Option<KeyspaceId> {
	let bytes = key.as_slice();
	let offset = OperatorStateKey::KEYSPACE_INNER_OFFSET as usize;
	if bytes.len() <= offset {
		return None;
	}
	Some(KeyspaceId(encode_u8(bytes[offset])))
}

impl PointDomain for TestDomain {
	type Dimension = OperatorId;
	type Key = OpaqueKey;
	type MetricBucket = KeyspaceId;
	type Row = EncodedPodRow;

	const METRIC_BUCKETS: usize = 256;

	const SCOPE: &'static str = "operator_point";

	fn metric_bucket(key: &EncodedKey) -> Option<usize> {
		keyspace_of(key).map(|keyspace| keyspace.0 as usize)
	}

	fn metric_bucket_at(index: usize) -> Self::MetricBucket {
		KeyspaceId(index as u8)
	}

	fn metric_bucket_name(bucket: Self::MetricBucket) -> Cow<'static, str> {
		bucket.name()
	}
}

#[derive(Clone, Copy, Debug)]
struct ChainingDomain;

impl PointDomain for ChainingDomain {
	type Dimension = OperatorId;
	type Key = OpaqueKey;
	type MetricBucket = KeyspaceId;
	type Row = EncodedPodRow;

	const METRIC_BUCKETS: usize = 256;

	const SCOPE: &'static str = "chaining_point";

	fn metric_bucket(key: &EncodedKey) -> Option<usize> {
		keyspace_of(key).map(|keyspace| keyspace.0 as usize)
	}

	fn supersede(resident: &mut Self::Row, incoming: Self::Row) -> bool {
		if incoming.len() < resident.len() {
			return false;
		}
		let mut merged = incoming.body().to_vec();
		merged.extend_from_slice(resident.body());
		*resident = EncodedPodRow::new(&merged);
		true
	}

	fn metric_bucket_at(index: usize) -> Self::MetricBucket {
		KeyspaceId(index as u8)
	}

	fn metric_bucket_name(bucket: Self::MetricBucket) -> Cow<'static, str> {
		bucket.name()
	}
}

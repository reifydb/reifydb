// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	ops::Bound,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
use reifydb_model::{
	interface::{catalog::flow::OperatorId, store::cursor::RangeCursor},
	key::{
		operator::state::{KeyspaceId, OperatorStateKey, group::GroupId, range::keyspace_inner_range},
		typed::{Edge, OpaqueKey, range::KeyRange},
	},
};
use reifydb_value::{byte_size::ByteSize, util::hash::Hash128};

use super::split_at_partitions;
use crate::cache::{
	coverage::{
		cursor::ServedChunk,
		interval::Interval,
		plan::{Segment, gap_guard::GapGuard},
	},
	range::{
		Materialize, RangeConfig, RangeScan, RangeTier,
		coverage_intervals::CoverageIntervals,
		tests::{TestDomain as D, TestPartition},
		write::MARKER_SWEEP_LIMIT,
	},
};

const OP: OperatorId = OperatorId(1);
const CACHED: KeyspaceId = KeyspaceId::ACCUMULATOR;
const UNCACHED: KeyspaceId = KeyspaceId::CUSTOM_UNMANAGED;

fn group() -> GroupId {
	GroupId::hashed(Hash128(10))
}

fn tier(limit: u64, gap_guard: usize) -> RangeTier<D> {
	RangeTier::<D>::new(RangeConfig {
		shard_bytes: Some(ByteSize::from_bytes(limit)),
		shards: 1,
		gap_guard: GapGuard::new(gap_guard),
		coverage_bytes: None,
		coverage_intervals: CoverageIntervals::DEFAULT,
	})
	.expect("a tier with a byte budget must be constructed")
}

fn roomy() -> RangeTier<D> {
	tier(ByteSize::from_mib(1).as_bytes(), 4)
}

fn key(keyspace: KeyspaceId, suffix: &[u8]) -> EncodedKey {
	OperatorStateKey::inner_encoded(group(), keyspace, suffix).into_encoded()
}

fn row(body: &str) -> EncodedPodRow {
	EncodedPodRow::new(body.as_bytes())
}

fn partition(keyspace: KeyspaceId) -> TestPartition {
	TestPartition {
		dimension: OP,
		group: group(),
		keyspace,
	}
}

fn whole(keyspace: KeyspaceId) -> Interval<OpaqueKey> {
	let (start, end) = partition(keyspace).span();
	Interval::new(start, end)
}

fn across(top: KeyspaceId, bottom: KeyspaceId) -> EncodedKeyRange {
	EncodedKeyRange::new(Bound::Included(key(top, b"")), keyspace_inner_range(group(), bottom).end)
}

fn claim(
	tier: &RangeTier<D>,
	range: &EncodedKeyRange,
	span: &Interval<OpaqueKey>,
	rows: &[(EncodedKey, EncodedPodRow)],
) -> Materialize {
	let scan = tier.plan_scan(OP, &KeyRange::from(range)).expect("the fixture range must be plannable");
	tier.materialize(&scan, span, rows)
}

fn spanning(from: &EncodedKey, to: &EncodedKey) -> Interval<OpaqueKey> {
	Interval::new(Edge::Key(from.clone()), Edge::Key(to.clone()))
}

fn drain(tier: &RangeTier<D>, scan: &RangeScan<D>, segment: &Interval<OpaqueKey>, limit: usize) -> Vec<String> {
	let mut cursor = RangeCursor::new();
	let mut out = Vec::new();
	while !cursor.is_exhausted() {
		let before = out.len();
		match tier.serve(scan, segment, &mut cursor, limit) {
			ServedChunk::Served(rows) => out.extend(rows
				.into_iter()
				.map(|(_, row)| String::from_utf8(row.body().to_vec()).expect("utf8"))),
			ServedChunk::Gap => break,
		}
		assert!(
			cursor.is_exhausted() || out.len() > before,
			"a chunk that reports more work must carry a row, or the caller's cursor never moves"
		);
	}
	out
}

fn intervals(tier: &RangeTier<D>) -> Vec<Interval<OpaqueKey>> {
	tier.coverage().read().set(OP).map(|set| set.iter().collect()).unwrap_or_default()
}

#[test]
fn a_materialize_that_read_a_row_before_its_removal_never_brings_the_row_back() {
	let tier = roomy();
	let range = keyspace_inner_range(group(), CACHED);
	let at = |suffix: &[u8]| key(CACHED, suffix);
	let span = spanning(&at(b"a"), &at(b"e"));
	assert!(claim(&tier, &range, &span, &[(at(b"a"), row("a1")), (at(b"b"), row("b1"))])
		== Materialize::Materialized);
	let late = tier.plan_scan(OP, &KeyRange::from(&range)).expect("a whole-keyspace range must be plannable");

	tier.retract_run(partition(CACHED), &[at(b"b")]);
	tier.materialize(&late, &span, &[(at(b"a"), row("a1")), (at(b"b"), row("b1"))]);

	let scan = tier.plan_scan(OP, &KeyRange::from(&range)).expect("a whole-keyspace range must be plannable");
	assert_eq!(drain(&tier, &scan, &span, 64), ["a1"], "the removed row must stay gone after the late materialize");
	assert_eq!(tier.lookup(OP, &at(b"b")), Some(None), "a point read must still prove the removed key absent");
}

#[test]
fn a_materialize_that_read_a_row_before_a_sweep_dropped_its_marker_is_refused() {
	let tier = roomy();
	let range = keyspace_inner_range(group(), CACHED);
	let at = |suffix: &[u8]| key(CACHED, suffix);
	let span = spanning(&at(b"a"), &at(b"e"));
	assert!(claim(&tier, &range, &span, &[(at(b"a"), row("a1")), (at(b"b"), row("b1"))])
		== Materialize::Materialized);
	let late = tier.plan_scan(OP, &KeyRange::from(&range)).expect("a whole-keyspace range must be plannable");

	let mut gone = vec![at(b"b")];
	gone.extend((1..MARKER_SWEEP_LIMIT as u32).map(|index| at(&[b"c".as_slice(), &index.to_be_bytes()].concat())));
	tier.retract_run(partition(CACHED), &gone);
	let outcome = tier.materialize(&late, &span, &[(at(b"a"), row("a1")), (at(b"b"), row("b1"))]);

	assert!(outcome == Materialize::Refused, "a read planned before the sweep must never land");
	let scan = tier.plan_scan(OP, &KeyRange::from(&range)).expect("a whole-keyspace range must be plannable");
	assert!(!drain(&tier, &scan, &span, 64).contains(&"b1".to_string()), "the removed row must stay gone");
	assert_eq!(
		tier.lookup(OP, &at(b"b")),
		Some(None),
		"the standing claim must still prove the removed key absent"
	);
}

#[test]
fn two_overlapping_materializes_compose_instead_of_clobbering_each_other() {
	let tier = roomy();
	let range = keyspace_inner_range(group(), CACHED);
	let at = |suffix: &[u8]| key(CACHED, suffix);

	assert!(claim(&tier, &range, &spanning(&at(b"a"), &at(b"c")), &[(at(b"a"), row("a1")), (at(b"b"), row("b1"))])
		== Materialize::Materialized);
	assert!(claim(
		&tier,
		&range,
		&spanning(&at(b"b"), &at(b"e")),
		&[(at(b"b"), row("b2")), (at(b"c"), row("c1")), (at(b"d"), row("d1"))]
	) == Materialize::Materialized);

	assert_eq!(intervals(&tier), [spanning(&at(b"a"), &at(b"e"))], "two touching claims must coalesce");

	let scan = tier.plan_scan(OP, &KeyRange::from(&range)).expect("a whole-keyspace range must be plannable");
	assert_eq!(
		drain(&tier, &scan, &spanning(&at(b"a"), &at(b"e")), 64),
		["a1", "b1", "c1", "d1"],
		"the resident row must survive the overlap, and the new keys must join it"
	);
}

#[test]
fn a_materialize_refused_for_the_budget_leaves_the_tier_exactly_as_it_found_it() {
	let tier = tier(512, 4);
	let range = keyspace_inner_range(group(), CACHED);
	let page: Vec<(EncodedKey, EncodedPodRow)> =
		(0..64u8).map(|index| (key(CACHED, &[index]), row("a fairly long row body"))).collect();

	assert!(
		claim(&tier, &range, &whole(CACHED), &page) == Materialize::Refused,
		"a span past the shard limit must be refused"
	);

	assert_eq!(tier.partitions(), 0, "a refused materialize must leave no partition behind");
	assert_eq!(tier.entries(), 0);
	assert_eq!(tier.intervals(), 0, "and no claim over the span it failed to materialize");
	assert_eq!(tier.resident_bytes(), ByteSize::ZERO, "a refused materialize must not be charged a byte");
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes());
	assert_eq!(tier.lookup(OP, &key(CACHED, &[0u8])), None);
	assert_eq!(tier.metrics().materializes_refused, 1);
	assert_eq!(tier.metrics().materializes, 0);
}

#[test]
fn a_materialize_that_races_a_retraction_leaves_the_tier_exactly_as_it_found_it() {
	let tier = roomy();
	let range = keyspace_inner_range(group(), CACHED);
	let at = key(CACHED, b"a");
	let scan = tier.plan_scan(OP, &KeyRange::from(&range)).expect("a whole-keyspace range must be plannable");

	tier.record_retraction();

	assert!(tier.materialize(&scan, &whole(CACHED), &[(at.clone(), row("v"))]) == Materialize::Refused);

	assert_eq!(tier.partitions(), 0, "a refused materialize must roll back the partition it created");
	assert_eq!(tier.entries(), 0);
	assert_eq!(tier.intervals(), 0, "and leave no claim behind over the span it failed to materialize");
	assert_eq!(tier.resident_bytes(), ByteSize::ZERO);
	assert_eq!(tier.resident_bytes(), tier.tallied_bytes());
	assert_eq!(tier.lookup(OP, &at), None, "the rolled back row must fall through, not answer");
	assert_eq!(tier.metrics().materializes_raced, 1);
	assert_eq!(tier.metrics().materializes, 0);
}

#[test]
fn a_cross_keyspace_span_is_split_so_every_segment_lies_in_one_partition() {
	let tier = roomy();
	let top = KeyspaceId::SESSION;
	let middle = KeyspaceId(top.0 - 1);
	let bottom = KeyspaceId(top.0 - 2);
	let range = across(top, bottom);

	for keyspace in [top, middle, bottom] {
		assert_ne!(keyspace, UNCACHED);
		assert!(claim(&tier, &range, &whole(keyspace), &[(key(keyspace, b"k"), row(&keyspace.name()))])
			== Materialize::Materialized);
	}

	assert_eq!(intervals(&tier).len(), 1, "the three claims must coalesce, or the split is not under test");

	let scan = tier.plan_scan(OP, &KeyRange::from(&range)).expect("a cross-keyspace range must be plannable");
	assert_eq!(
		scan.segments(),
		[Segment::Resident(whole(top)), Segment::Resident(whole(middle)), Segment::Resident(whole(bottom))],
		"one coalesced claim must split into one segment per partition, in ascending key order"
	);

	let served: Vec<String> = scan
		.segments()
		.iter()
		.flat_map(|segment| match segment {
			Segment::Resident(interval) => drain(&tier, &scan, interval, 64),
			Segment::Gap {
				..
			} => Vec::new(),
		})
		.collect();
	assert_eq!(
		served,
		[top.name(), middle.name(), bottom.name()],
		"every partition must answer its own slice, and none may be skipped"
	);
}

#[test]
fn a_wide_gap_stays_one_piece_while_ram_still_splits_once_per_partition() {
	let top = KeyspaceId(UNCACHED.0 + 8);
	let bottom = KeyspaceId(UNCACHED.0 + 1);
	let span = Interval::new(whole(top).start, whole(bottom).end);

	let mut gap = Vec::new();
	split_at_partitions::<D>(
		OP,
		None,
		&Segment::Gap {
			interval: span.clone(),
			exempt: false,
		},
		&mut gap,
	);
	assert_eq!(
		gap,
		[(
			Segment::Gap {
				interval: span.clone(),
				exempt: false,
			},
			Some(partition(top))
		)],
		"a gap over cached keyspaces must come back as one piece carrying its first partition"
	);

	let mut ram = Vec::new();
	split_at_partitions::<D>(OP, None, &Segment::Resident(span), &mut ram);
	assert_eq!(
		ram.len(),
		(bottom.0..=top.0).len(),
		"a RAM segment must still yield one piece per partition, or serve answers only the first"
	);
	assert!(
		ram.iter().all(|(segment, partition)| matches!(segment, Segment::Resident(_)) && partition.is_some()),
		"every RAM piece must name the partition that serves it"
	);
}

#[test]
fn a_claim_over_a_partition_holding_nothing_plans_no_segment_and_no_gap() {
	let tier = roomy();
	let top = KeyspaceId::DISTINCT_ENTRY;
	let bottom = KeyspaceId::ACCUMULATOR;
	let range = across(top, bottom);

	assert!(claim(&tier, &range, &whole(top), &[]) == Materialize::Materialized);
	assert!(claim(&tier, &range, &whole(bottom), &[(key(bottom, b"k"), row("k"))]) == Materialize::Materialized);
	assert_eq!(intervals(&tier).len(), 1, "the two claims must coalesce, or the drop is not under test");
	assert_eq!(tier.partitions(), 1, "only the keyspace holding a row may hold a partition");

	let before = tier.metrics().hits;
	let scan = tier.plan_scan(OP, &KeyRange::from(&range)).expect("a two-keyspace range must be plannable");

	assert_eq!(
		scan.segments(),
		[Segment::Resident(whole(bottom))],
		"the piece addressing the unmaterialised partition must be dropped, not served empty"
	);
	assert_eq!(
		scan.gaps(),
		0,
		"and the span it covered must not become a gap, or the reader pays a persistent read for a \
		 span the claim proved empty"
	);
	assert_eq!(
		tier.metrics().hits - before,
		2,
		"both pieces must still tally as hits, or dropping one rewrites the hit rate the tier reports"
	);
	assert_eq!(
		drain(&tier, &scan, &whole(bottom), 64),
		["k"],
		"the partition that does hold a row must still answer it"
	);
}

#[test]
fn a_serve_refuses_a_plan_a_retraction_raced() {
	let raced = key(CACHED, b"b");
	let armed = Arc::new(AtomicBool::new(false));
	let tier = {
		let armed = armed.clone();
		RangeTier::<D>::with_serve_interlock(
			RangeConfig {
				shard_bytes: Some(ByteSize::from_mib(1)),
				shards: 1,
				gap_guard: GapGuard::new(4),
				coverage_bytes: None,
				coverage_intervals: CoverageIntervals::DEFAULT,
			},
			Box::new(move |tier: &RangeTier<D>| {
				if armed.swap(false, Ordering::SeqCst) {
					tier.record_retraction();
				}
			}),
		)
		.expect("a tier with a byte budget must be constructed")
	};
	let range = keyspace_inner_range(group(), CACHED);
	assert!(
		claim(&tier, &range, &whole(CACHED), &[(key(CACHED, b"a"), row("a")), (raced.clone(), row("b"))])
			== Materialize::Materialized,
		"the fixture must publish its claim, or the race under test never arose"
	);

	armed.store(true, Ordering::SeqCst);
	let scan = tier.plan_scan(OP, &KeyRange::from(&range)).expect("a whole-keyspace range must be plannable");
	let mut cursor = RangeCursor::new();
	let served = tier.serve(&scan, &whole(CACHED), &mut cursor, 64);

	assert!(!armed.load(Ordering::SeqCst), "the seam hook never fired, so the invariant went unchecked");
	assert!(
		matches!(served, ServedChunk::Gap),
		"a chunk whose claim was retracted mid-walk must be refused, not served from a stale plan"
	);
	assert!(!cursor.is_exhausted(), "a refused chunk must leave the cursor untouched");
}

#[test]
fn a_refused_materialize_leaves_no_older_row_behind_when_another_write_landed_in_its_shard() {
	// An older row left behind is skipped as resident by the next materialize, which then claims over it and serves
	// it.
	let raced = key(CACHED, b"b");
	let armed = Arc::new(AtomicBool::new(true));
	let tier = {
		let armed = armed.clone();
		RangeTier::<D>::with_interlock(
			RangeConfig {
				shard_bytes: Some(ByteSize::from_mib(1)),
				shards: 1,
				gap_guard: GapGuard::new(4),
				coverage_bytes: None,
				coverage_intervals: CoverageIntervals::DEFAULT,
			},
			Box::new(move |tier: &RangeTier<D>, _| {
				if armed.swap(false, Ordering::SeqCst) {
					tier.insert(OP, key(CACHED, b"z"), row("other"));
				}
			}),
		)
		.expect("a tier with a byte budget must be constructed")
	};
	let range = keyspace_inner_range(group(), CACHED);
	let slow = tier.plan_scan(OP, &KeyRange::from(&range)).expect("plannable");
	let read_before_the_flush = [(raced.clone(), row("old"))];
	tier.record_retraction();
	assert!(tier.materialize(&slow, &whole(CACHED), &read_before_the_flush) == Materialize::Refused);
	assert!(!armed.load(Ordering::SeqCst), "the other write never landed inside the materialize");

	let read_after_the_flush = [(raced.clone(), row("new")), (key(CACHED, b"z"), row("other"))];
	assert!(claim(&tier, &range, &whole(CACHED), &read_after_the_flush) == Materialize::Materialized);
	let scan = tier.plan_scan(OP, &KeyRange::from(&range)).expect("plannable");
	let mut cursor = RangeCursor::new();
	let ServedChunk::Served(served) = tier.serve(&scan, &whole(CACHED), &mut cursor, 64) else {
		panic!("the claimed span must be served");
	};
	let found = served.into_iter().find(|(at, _)| *at == raced).map(|(_, found)| found);
	assert_eq!(found, Some(row("new")), "the scan was served the row the refused materialize left behind");
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	ops::{Bound, Range},
};

use reifydb_codec::{key::encoded::EncodedKey, row::operator::state::decode};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::due::TumblingSealSuffix,
		state::{KeyspaceId, group::GroupId, mask::KeyspaceMask},
	},
	state::{timer::StateStore, typed::SuffixBytes},
};
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{error::ValueError, util::hash::Hash128, value::datetime::DateTime};

use crate::{
	factory::coord::event_coord_at_millis,
	operator::{
		host::TxnHostContext,
		state::{
			forget_pass::{Forgetter, drain_group, enqueue},
			seal::coord::Coord,
			tests::MockStore,
		},
	},
	transaction::{FlowTransaction, substrate::tests::persist, tests::FlowTxn},
	window::{
		accumulator::{
			AccumulatorOp,
			tests::{SumAccumulator, events},
		},
		coord::{ByDateTime, ByU8},
		engine::{
			EmitKind, WindowReindex, WindowResult,
			config::WindowEngineConfig,
			tumbling::{TumblingBuckets, TumblingEngine, TumblingIndexEntry},
		},
		span::{WindowAnchor, WindowSpan},
	},
};

const SEAL_BUDGET: usize = 256;

fn test_config() -> WindowEngineConfig {
	WindowEngineConfig::builder().build()
}

fn row_key(group: &u32, window_start: ByDateTime) -> EncodedKey {
	EncodedKey::builder().u32(*group).u64(window_start.to_order()).build()
}

fn slot_key(group: &u32, window_start: ByDateTime) -> (GroupId, EncodedKey) {
	(GroupId::of(&row_key(group, window_start)), EncodedKey::new(Vec::new()))
}

fn order_of<Contribution>(
	buckets: &TumblingBuckets<u32, ByDateTime, Contribution>,
) -> Vec<(u32, WindowSpan<ByDateTime>)> {
	buckets.keys().cloned().collect()
}

fn apply_sums(
	engine: &mut TumblingEngine<u32, ByDateTime, SumAccumulator>,
	store: &mut MockStore,
	buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>>,
) -> Result<Vec<WindowResult<u32, ByDateTime, i64>>, ValueError> {
	let order = order_of(&buckets);
	engine.apply(store, buckets, &order, slot_key, SumAccumulator::default)
}

fn seed_window(store: &mut MockStore, window_start: i64, contribution: i64) -> WindowResult<u32, ByDateTime, i64> {
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let mut buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>> = BTreeMap::new();
	buckets.insert(
		(1u32, WindowSpan::new(event_coord_at_millis(window_start), event_coord_at_millis(window_start + 1))),
		events([(AccumulatorOp::Add, contribution)]),
	);
	let mut results = apply_sums(&mut engine, store, buckets).expect("apply");
	results.pop().expect("one window")
}

fn group_slot(group: &u32, window_start: ByDateTime) -> (GroupId, EncodedKey) {
	(GroupId::window(Hash128(u128::from(*group)), window_start.to_order()), EncodedKey::new(Vec::new()))
}

fn apply_group_scoped(
	engine: &mut TumblingEngine<u32, ByDateTime, SumAccumulator>,
	store: &mut MockStore,
	buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>>,
) -> Vec<WindowResult<u32, ByDateTime, i64>> {
	let order = order_of(&buckets);
	engine.apply(store, buckets, &order, group_slot, SumAccumulator::default).expect("apply")
}

fn one_bucket(group: u32, window_start: i64, contribution: i64) -> TumblingBuckets<u32, ByDateTime, Vec<i64>> {
	let mut buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>> = BTreeMap::new();
	buckets.insert(
		(group, WindowSpan::new(event_coord_at_millis(window_start), event_coord_at_millis(window_start + 1))),
		events([(AccumulatorOp::Add, contribution)]),
	);
	buckets
}

#[test]
fn group_scoped_windows_keep_separate_state_under_one_shared_row_key() {
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());

	let mut buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>> = BTreeMap::new();
	buckets.insert(
		(1u32, WindowSpan::new(event_coord_at_millis(0), event_coord_at_millis(1))),
		events([(AccumulatorOp::Add, 5)]),
	);
	buckets.insert(
		(1u32, WindowSpan::new(event_coord_at_millis(100), event_coord_at_millis(101))),
		events([(AccumulatorOp::Add, 7)]),
	);
	buckets.insert(
		(2u32, WindowSpan::new(event_coord_at_millis(0), event_coord_at_millis(1))),
		events([(AccumulatorOp::Add, 9)]),
	);
	let results = apply_group_scoped(&mut engine, &mut store, buckets);

	assert_eq!(results.len(), 3);
	let mut rows: Vec<u64> = results.iter().map(|r| r.row_number.0).collect();
	rows.sort_unstable();
	rows.dedup();
	assert_eq!(rows.len(), 3, "each window must own a row of its own despite the shared row key");
	let mut values: Vec<i64> = results.iter().map(|r| r.value).collect();
	values.sort_unstable();
	assert_eq!(values, vec![5, 7, 9], "no window may see another's contributions");

	let mut restarted = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let out = apply_group_scoped(&mut restarted, &mut store, one_bucket(1, 0, 1));
	assert_eq!(out[0].value, 6, "the reloaded accumulator carries only window (1, 0)");
}

#[test]
fn a_window_whose_accumulator_was_forgotten_updates_its_row_rather_than_inserting_a_second() {
	let mut store = MockStore::default();
	let published = seed_window(&mut store, 0, 5);
	let group = GroupId::of(&row_key(&1, event_coord_at_millis(0)));
	let swept = store.group_sweep(&[group], usize::MAX, KeyspaceMask::data()).unwrap().rows;
	assert!(!swept.is_empty(), "precondition: the forget pass erased the accumulator");
	TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config()).forget(&mut store, &swept).unwrap();
	assert!(store.contains_row_mapping(group), "precondition: the identity half must survive the data phase");

	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let results = apply_sums(&mut engine, &mut store, one_bucket(1, 0, 3)).expect("apply");

	assert_eq!(results.len(), 1);
	assert_eq!(results[0].row_number, published.row_number, "the woken window keeps the row it published");
	assert_eq!(
		results[0].kind,
		EmitKind::Update,
		"the published row survived the sweep, so this is an update and not a second insert"
	);
}

#[test]
fn a_window_updated_twice_keeps_its_first_row_and_first_time_without_a_mapping() {
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let first = apply_sums(&mut engine, &mut store, one_bucket(1, 0, 5)).expect("apply");
	let second = apply_sums(&mut engine, &mut store, one_bucket(1, 0, 3)).expect("apply");
	let third = apply_sums(&mut engine, &mut store, one_bucket(1, 0, 2)).expect("apply");

	assert_eq!(first[0].kind, EmitKind::Insert);
	assert_eq!(second[0].kind, EmitKind::Update);
	assert_eq!(third[0].kind, EmitKind::Update);
	assert_eq!(second[0].row_number, first[0].row_number, "an update must address the inserted row");
	assert_eq!(third[0].row_number, first[0].row_number, "a second update must address the inserted row");
	assert_eq!(first[0].first_time, Some(event_coord_at_millis(0).as_time().unwrap()));
	assert_eq!(third[0].first_time, first[0].first_time, "first time is fixed when the window is created");
	assert!(
		!store.contains_row_mapping(GroupId::of(&row_key(&1, event_coord_at_millis(0)))),
		"a live window keeps its row in its record; a mapping here means the hot path wrote identity state"
	);

	let other = apply_sums(&mut engine, &mut store, one_bucket(2, 0, 1)).expect("apply");
	assert_eq!(
		other[0].row_number.0,
		first[0].row_number.0 + 1,
		"the two updates minted nothing, so the next window takes the next number"
	);
}

fn apply_row_window(
	store: &mut MockStore,
	at_millis: i64,
	event: (AccumulatorOp, i64),
) -> WindowResult<u32, ByU8, i64> {
	store.set_batch_time(DateTime::from_millis(at_millis));
	let mut engine = TumblingEngine::<u32, ByU8, SumAccumulator>::new(test_config());
	let mut buckets: TumblingBuckets<u32, ByU8, Vec<i64>> = BTreeMap::new();
	buckets.insert((1u32, WindowSpan::new(ByU8(0), ByU8(1))), events([event]));
	let order: Vec<(u32, WindowSpan<ByU8>)> = buckets.keys().cloned().collect();
	let row_slot = |group: &u32, start: ByU8| {
		let key = EncodedKey::builder().u32(*group).u64(start.0).build();
		(GroupId::of(&key), EncodedKey::new(Vec::new()))
	};
	let mut results = engine.apply(store, buckets, &order, row_slot, SumAccumulator::default).expect("apply");
	results.pop().expect("one window")
}

#[test]
fn a_window_withdrawn_then_republished_takes_a_new_first_time() {
	let mut store = MockStore::default();
	let inserted = apply_row_window(&mut store, 1000, (AccumulatorOp::Add, 5));
	let withdrawn = apply_row_window(&mut store, 2000, (AccumulatorOp::Remove, 5));
	let reinserted = apply_row_window(&mut store, 3000, (AccumulatorOp::Add, 7));

	assert_eq!(inserted.kind, EmitKind::Insert);
	assert_eq!(inserted.first_time, Some(DateTime::from_millis(1000)));
	assert_eq!(withdrawn.kind, EmitKind::Remove);
	assert_eq!(withdrawn.first_time, Some(DateTime::from_millis(1000)), "a withdraw retracts the row it published");
	assert_eq!(reinserted.kind, EmitKind::Insert);
	assert_eq!(
		reinserted.first_time,
		Some(DateTime::from_millis(3000)),
		"a fresh row takes the time it was created"
	);
}

#[test]
fn an_update_carries_the_value_published_before_it_as_prior() {
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let first = apply_sums(&mut engine, &mut store, one_bucket(1, 0, 5)).expect("apply");
	let second = apply_sums(&mut engine, &mut store, one_bucket(1, 0, 3)).expect("apply");
	let third = apply_sums(&mut engine, &mut store, one_bucket(1, 0, 2)).expect("apply");

	assert_eq!(first[0].prior, None, "an insert has no pre-image");
	assert_eq!(second[0].prior, Some(first[0].value));
	assert_eq!(third[0].prior, Some(second[0].value));
	assert_eq!(third[0].value, 10);
}

#[test]
fn a_fully_forgotten_window_leaves_no_state_and_no_mapping_behind() {
	let mut store = MockStore::default();
	seed_window(&mut store, 0, 5);
	let group = GroupId::of(&row_key(&1, event_coord_at_millis(0)));
	enqueue(&mut store, &[group]).unwrap();

	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let drained = drain_group(&mut store, group, &mut engine, usize::MAX).unwrap();

	assert!(!drained.still_queued, "an unbounded drain finishes the group in one pass");
	assert!(
		store.group_sweep(&[group], usize::MAX, KeyspaceMask::data()).unwrap().rows.is_empty(),
		"no data row of the forgotten window may survive"
	);
	assert!(
		!store.contains_row_mapping(group),
		"the row moved out by the forget pass must be forgotten with the group"
	);

	let mut woken = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let out = apply_sums(&mut woken, &mut store, one_bucket(1, 0, 4)).expect("apply");
	assert_eq!(out[0].kind, EmitKind::Insert, "a fully forgotten window starts over as a new row");
}

#[test]
fn a_window_that_publishes_nothing_mints_no_identity() {
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());

	let mut buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>> = BTreeMap::new();
	buckets.insert(
		(1u32, WindowSpan::new(event_coord_at_millis(0), event_coord_at_millis(1))),
		events([(AccumulatorOp::Remove, 5)]),
	);
	let results = apply_sums(&mut engine, &mut store, buckets).expect("apply");

	assert!(results.is_empty(), "a window that finalizes to nothing publishes nothing");
	assert!(
		!store.contains_row_mapping(GroupId::of(&row_key(&1, event_coord_at_millis(0)))),
		"and must leave no identity behind for a row it never published"
	);

	let mut woken = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let out = apply_sums(&mut woken, &mut store, one_bucket(1, 0, 4)).expect("apply");

	assert_eq!(out[0].kind, EmitKind::Insert, "the first row this window publishes is an insert");
}

#[test]
fn accumulator_survives_restart() {
	let mut store = MockStore::default();

	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let mut buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>> = BTreeMap::new();
	buckets.insert(
		(1u32, WindowSpan::new(event_coord_at_millis(0), event_coord_at_millis(1))),
		events([(AccumulatorOp::Add, 5)]),
	);
	let published: Vec<WindowResult<u32, ByDateTime, i64>> = apply_sums(&mut engine, &mut store, buckets).unwrap();
	assert_eq!(published.len(), 1);
	assert!(matches!(published[0].kind, EmitKind::Insert));
	assert_eq!(published[0].value, 5);

	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let mut buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>> = BTreeMap::new();
	buckets.insert(
		(1u32, WindowSpan::new(event_coord_at_millis(0), event_coord_at_millis(1))),
		events([(AccumulatorOp::Remove, 5)]),
	);
	let withdrawn: Vec<WindowResult<u32, ByDateTime, i64>> = apply_sums(&mut engine, &mut store, buckets).unwrap();

	assert_eq!(withdrawn.len(), 1, "emptying the window emits exactly one terminal diff");
	assert!(
		matches!(withdrawn[0].kind, EmitKind::Remove),
		"the window emptied under retraction, so the last published row must be withdrawn"
	);
	assert_eq!(withdrawn[0].value, 5, "the withdrawn value is the reloaded pre-batch accumulator output");
	assert_eq!(
		withdrawn[0].row_number, published[0].row_number,
		"the withdrawal targets the same row that was published"
	);
}

#[test]
fn accumulator_survives_lru_eviction() {
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());

	let mut published_group_1: Vec<WindowResult<u32, ByDateTime, i64>> = Vec::new();
	for group in 1u32..=11u32 {
		let mut buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>> = BTreeMap::new();
		buckets.insert(
			(group, WindowSpan::new(event_coord_at_millis(0), event_coord_at_millis(1))),
			events([(AccumulatorOp::Add, i64::from(group))]),
		);
		let out: Vec<WindowResult<u32, ByDateTime, i64>> =
			apply_sums(&mut engine, &mut store, buckets).unwrap();
		if group == 1 {
			published_group_1 = out;
		}
	}
	assert_eq!(published_group_1.len(), 1);
	assert!(matches!(published_group_1[0].kind, EmitKind::Insert));
	assert_eq!(published_group_1[0].value, 1);

	let mut buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>> = BTreeMap::new();
	buckets.insert(
		(1u32, WindowSpan::new(event_coord_at_millis(0), event_coord_at_millis(1))),
		events([(AccumulatorOp::Remove, 1)]),
	);
	let withdrawn: Vec<WindowResult<u32, ByDateTime, i64>> = apply_sums(&mut engine, &mut store, buckets).unwrap();

	assert_eq!(withdrawn.len(), 1, "emptying the evicted window emits exactly one terminal diff");
	assert!(
		matches!(withdrawn[0].kind, EmitKind::Remove),
		"the evicted window emptied under retraction, so the last published row must be withdrawn"
	);
	assert_eq!(withdrawn[0].value, 1, "the withdrawn value is the reloaded accumulator output for group 1");
	assert_eq!(
		withdrawn[0].row_number, published_group_1[0].row_number,
		"the withdrawal targets the same row that was published for group 1"
	);
}

fn seed_due_windows(
	engine: &mut TumblingEngine<u32, ByDateTime, SumAccumulator>,
	store: &mut MockStore,
	windows: u32,
	due: u64,
) {
	let groups: Vec<u32> = (0..windows).collect();
	let entries: Vec<WindowReindex<'_, u32, ByDateTime>> = groups
		.iter()
		.map(|group| WindowReindex {
			group,
			window_start: event_coord_at_millis(0),
			id: GroupId::window(Hash128(u128::from(*group)), 0),
			prior: None,
			new: Some(due),
		})
		.collect();
	engine.reindex_windows(store, &entries).expect("reindex");
}

fn seal_backlog(
	engine: &mut TumblingEngine<u32, ByDateTime, SumAccumulator>,
	store: &mut MockStore,
	threshold: u64,
) -> Vec<usize> {
	let mut rounds = Vec::new();
	loop {
		let sealed = engine.seal_due_within(store, threshold, SEAL_BUDGET).expect("seal").len();
		engine.earliest_seal(store).expect("earliest");
		if sealed == 0 {
			return rounds;
		}
		rounds.push(sealed);
	}
}

#[test]
fn a_seal_backlog_drains_in_budgeted_batches_and_leaves_nothing_due() {
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	seed_due_windows(&mut engine, &mut store, 1_000, 500);

	let rounds = seal_backlog(&mut engine, &mut store, 500);

	assert_eq!(rounds, vec![256, 256, 256, 232]);
	assert_eq!(
		engine.earliest_seal(&mut store).expect("earliest"),
		None,
		"a drained backlog must leave no seal armed"
	);
}

#[test]
fn a_budgeted_seal_backlog_seals_every_window_once_in_the_fewest_rounds() {
	// A round that pops a seal entry twice or leaves one behind shows as a wrong total, round count or leftover.
	for windows in [256u32, 4_096, 16_384] {
		let mut store = MockStore::default();
		let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
		seed_due_windows(&mut engine, &mut store, windows, 500);

		let rounds = seal_backlog(&mut engine, &mut store, 500);

		assert_eq!(rounds.iter().sum::<usize>(), windows as usize, "{windows} windows sealed in {rounds:?}");
		assert_eq!(
			rounds.len(),
			(windows as usize).div_ceil(SEAL_BUDGET),
			"{windows} windows sealed in {rounds:?}"
		);
		assert!(seal_queue(&mut store).is_empty(), "{windows} windows left seal entries behind");
	}
}

#[test]
fn a_window_due_later_is_not_read_while_an_earlier_backlog_seals() {
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	seed_due_windows(&mut engine, &mut store, 100, 500);
	let later: Vec<u32> = (10_000..14_096).collect();
	let entries: Vec<WindowReindex<'_, u32, ByDateTime>> = later
		.iter()
		.map(|group| WindowReindex {
			group,
			window_start: event_coord_at_millis(0),
			id: GroupId::window(Hash128(u128::from(*group)), 0),
			prior: None,
			new: Some(9_000),
		})
		.collect();
	engine.reindex_windows(&mut store, &entries).expect("reindex");

	let rounds = seal_backlog(&mut engine, &mut store, 500);

	assert_eq!(rounds, vec![100]);
	let left: usize = seal_queue(&mut store).iter().map(|(_, groups)| groups.len()).sum();
	assert_eq!(left, 4_096, "sealing 100 due windows must leave every one of the 4096 later ones queued");
	assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), Some(9_000));
}

#[test]
fn a_window_whose_due_instant_moves_owns_one_due_row_at_the_new_instant() {
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	seed_due_windows(&mut engine, &mut store, 1, 500);

	engine.reindex_windows(
		&mut store,
		&[WindowReindex {
			group: &0u32,
			window_start: event_coord_at_millis(0),
			id: GroupId::window(Hash128(0), 0),
			prior: Some(500),
			new: Some(900),
		}],
	)
	.expect("reindex");

	let rows = seal_queue(&mut store);
	assert_eq!(rows.len(), 1, "the window must own exactly one due row");
	assert!(engine.seal_due_within(&mut store, 500, SEAL_BUDGET).expect("seal").is_empty());
	assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), Some(900));
	assert_eq!(engine.seal_due_within(&mut store, 900, SEAL_BUDGET).expect("seal").len(), 1);
}

#[test]
fn a_withdrawn_window_leaves_no_due_row_and_is_never_sealed() {
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	seed_due_windows(&mut engine, &mut store, 1, 500);

	engine.reindex_windows(
		&mut store,
		&[WindowReindex {
			group: &0u32,
			window_start: event_coord_at_millis(0),
			id: GroupId::window(Hash128(0), 0),
			prior: Some(500),
			new: None,
		}],
	)
	.expect("reindex");

	let rows = seal_queue(&mut store);
	assert!(rows.is_empty(), "the withdrawn window must leave no due row");
	assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), None);
	assert!(engine.seal_due_within(&mut store, 10_000, SEAL_BUDGET).expect("seal").is_empty());
}

#[test]
fn a_seal_takes_the_window_due_exactly_at_the_threshold_and_leaves_the_next_one() {
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	seed_due_windows(&mut engine, &mut store, 1, 500);
	engine.reindex_windows(
		&mut store,
		&[WindowReindex {
			group: &1u32,
			window_start: event_coord_at_millis(0),
			id: GroupId::window(Hash128(1), 0),
			prior: None,
			new: Some(501),
		}],
	)
	.expect("reindex");

	let sealed = engine.seal_due_within(&mut store, 500, SEAL_BUDGET).expect("seal");

	assert_eq!(sealed, vec![GroupId::window(Hash128(0), 0)]);
	assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), Some(501));
}

#[test]
fn a_fresh_engine_seals_the_due_rows_an_earlier_engine_left_in_the_store() {
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	seed_due_windows(&mut engine, &mut store, 2, 500);

	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), Some(500));
	let sealed = engine.seal_due_within(&mut store, 500, SEAL_BUDGET).expect("seal");

	assert_eq!(sealed.len(), 2);
	let rows = seal_queue(&mut store);
	assert!(rows.is_empty(), "a sealed window must leave no due row");
	assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), None);
}

fn opened_at(start: u64, groups: Range<u32>) -> Vec<(u64, GroupId)> {
	groups.map(|group| (start, GroupId::window(Hash128(u128::from(group)), start))).collect()
}

fn indexed_lists(store: &mut MockStore) -> Vec<Vec<GroupId>> {
	seal_queue(store).into_iter().map(|(_, groups)| groups).collect()
}

fn sorted_ids(mut ids: Vec<GroupId>) -> Vec<GroupId> {
	ids.sort();
	ids
}

fn ids_of(opened: &[(u64, GroupId)]) -> Vec<GroupId> {
	sorted_ids(opened.iter().map(|(_, id)| *id).collect())
}

#[test]
fn windows_opened_together_share_one_index_row_per_start_and_each_is_listed_once() {
	// A window missing from its list never seals, and one listed twice is queued for forgetting twice.
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let first = opened_at(500, 0..3);
	let second = opened_at(900, 0..2);
	let mixed = vec![first[0], second[0], first[1], second[1], first[2]];

	engine.index_opened(&mut store, &mixed).expect("index");

	let lists = indexed_lists(&mut store);
	assert_eq!(lists.len(), 2, "each start must own exactly one row");
	assert_eq!(sorted_ids(lists.concat()), ids_of(&mixed), "every window must be listed exactly once");
	let sealed = engine.seal_due_within(&mut store, 500, SEAL_BUDGET).expect("seal");
	assert_eq!(sorted_ids(sealed), ids_of(&first), "a window must never seal at another start's instant");
	let sealed = engine.seal_due_within(&mut store, 900, SEAL_BUDGET).expect("seal");
	assert_eq!(sorted_ids(sealed), ids_of(&second), "the later windows must still seal at their own start");
}

#[test]
fn more_windows_than_one_index_row_holds_spill_into_a_second_row_and_all_seal() {
	// Windows past the cap that are not written to a second row never seal and their state leaks.
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let opened = opened_at(500, 0..513);

	engine.index_opened(&mut store, &opened).expect("index");

	let mut sizes: Vec<usize> = indexed_lists(&mut store).iter().map(Vec::len).collect();
	sizes.sort();
	assert_eq!(sizes, vec![1, 512], "a row must never list more than 512 windows");
	let sealed = engine.seal_due_within(&mut store, 500, usize::MAX).expect("seal");
	assert_eq!(sorted_ids(sealed), ids_of(&opened), "every window must seal exactly once");
	assert!(indexed_lists(&mut store).is_empty(), "a sealed window must leave no due row");
}

#[test]
fn a_later_batch_at_the_same_start_never_overwrites_the_windows_indexed_before_it() {
	// Two batches writing one key lose the first batch's windows, which then never seal.
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let earlier = opened_at(500, 0..3);
	let later = opened_at(500, 3..5);

	engine.index_opened(&mut store, &earlier).expect("index");
	engine.index_opened(&mut store, &later).expect("index");

	assert_eq!(indexed_lists(&mut store).len(), 2, "each batch must keep its own row");
	let sealed = engine.seal_due_within(&mut store, 500, SEAL_BUDGET).expect("seal");
	assert_eq!(sorted_ids(sealed), ids_of(&[earlier, later].concat()), "both batches' windows must seal");
}

#[test]
fn windows_opened_below_the_settled_earliest_lower_it_and_seal_on_time() {
	// An earliest that stays above a newly opened window arms the seal timer late, so the window seals late.
	let mut store = MockStore::default();
	let mut engine = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let later = opened_at(900, 0..2);
	let earlier = opened_at(500, 0..2);
	engine.index_opened(&mut store, &later).expect("index");
	assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), Some(900), "precondition: settled at 900");

	engine.index_opened(&mut store, &earlier).expect("index");

	assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), Some(500));
	let sealed = engine.seal_due_within(&mut store, 500, SEAL_BUDGET).expect("seal");
	assert_eq!(sorted_ids(sealed), ids_of(&earlier));
	assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), Some(900));
}

const OP: OperatorId = OperatorId(7);

fn window_id(group: u32) -> GroupId {
	GroupId::window(Hash128(u128::from(group)), 0)
}

fn window_at(group: &u32, prior: Option<u64>, new: Option<u64>) -> WindowReindex<'_, u32, ByDateTime> {
	WindowReindex {
		group,
		window_start: event_coord_at_millis(0),
		id: window_id(*group),
		prior,
		new,
	}
}

fn seal_queue(store: &mut dyn StateStore) -> Vec<(u64, Vec<GroupId>)> {
	store.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL, Bound::Unbounded, usize::MAX)
		.expect("the seal queue reads")
		.into_iter()
		.map(|(key, row)| {
			let key = TumblingSealSuffix::from_suffix_bytes(key.as_slice()).expect("a seal key decodes");
			(key.threshold.0, decode::<TumblingIndexEntry>(&row).expect("a seal row decodes").groups)
		})
		.collect()
}

#[test]
fn a_budgeted_seal_pops_the_earliest_threshold_first_and_finishes_a_split_threshold_next_pass() {
	// A descending queue seals the latest window first; a split threshold that lost its rest never seals.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut host = TxnHostContext::new(&mut txn, OP);
	let mut tumbling = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let groups = [0u32, 1, 2, 3, 4];
	let entries: Vec<_> = groups
		.iter()
		.zip([300, 500, 500, 500, 900])
		.map(|(group, due)| window_at(group, None, Some(due)))
		.collect();
	tumbling.reindex_windows(&mut host, &entries).expect("reindex");

	let first = tumbling.seal_due_within(&mut host, 500, 2).expect("seal");
	assert_eq!(first.len(), 2, "the budget caps one pass");
	assert_eq!(first[0], window_id(0), "the earliest threshold must seal first");
	let second = tumbling.seal_due_within(&mut host, 500, 2).expect("seal");
	assert_eq!(second.len(), 2, "the rest of the split threshold must seal in the next pass");
	assert_eq!(sorted_ids([first, second].concat()), sorted_ids((0..4).map(window_id).collect()));
	assert!(tumbling.seal_due_within(&mut host, 500, 2).expect("seal").is_empty());
	assert_eq!(tumbling.earliest_seal(&mut host).expect("earliest"), Some(900));
}

#[test]
fn a_reindexed_window_moves_its_one_seal_row_and_earliest_follows_it() {
	// A move that leaves the old row behind seals the window twice; an earliest left behind seals it off time.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut host = TxnHostContext::new(&mut txn, OP);
	let mut tumbling = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	tumbling.reindex_windows(&mut host, &[window_at(&0, None, Some(500))]).expect("reindex");
	assert_eq!(tumbling.earliest_seal(&mut host).expect("earliest"), Some(500));

	tumbling.reindex_windows(&mut host, &[window_at(&0, Some(500), Some(900))]).expect("reindex");
	assert_eq!(seal_queue(&mut host), vec![(900, vec![window_id(0)])], "a later move must leave one row");
	assert_eq!(tumbling.earliest_seal(&mut host).expect("earliest"), Some(900));

	tumbling.reindex_windows(&mut host, &[window_at(&0, Some(900), Some(200))]).expect("reindex");
	assert_eq!(seal_queue(&mut host), vec![(200, vec![window_id(0)])], "an earlier move must leave one row");
	assert_eq!(tumbling.earliest_seal(&mut host).expect("earliest"), Some(200));
	assert!(tumbling.seal_due_within(&mut host, 199, SEAL_BUDGET).expect("seal").is_empty());
	assert_eq!(tumbling.seal_due_within(&mut host, 200, SEAL_BUDGET).expect("seal"), vec![window_id(0)]);
	assert_eq!(tumbling.earliest_seal(&mut host).expect("earliest"), None);
}

#[test]
fn a_dropped_txn_leaves_the_committed_seal_queue_as_it_was() {
	// A pop or an arm that leaked out of a dropped txn loses a window that never sealed or arms a ghost.
	let engine = TestEngine::new();
	let mut tumbling = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let mut committed = engine.flow_txn().deferred();
	tumbling.reindex_windows(&mut TxnHostContext::new(&mut committed, OP), &[window_at(&0, None, Some(500))])
		.expect("reindex");
	persist(&engine.inner().operator_state(), &committed.take_pending());
	{
		let mut dropped = engine.flow_txn().deferred();
		let mut host = TxnHostContext::new(&mut dropped, OP);
		assert_eq!(tumbling.seal_due_within(&mut host, 500, SEAL_BUDGET).expect("seal"), vec![window_id(0)]);
		tumbling.reindex_windows(&mut host, &[window_at(&1, None, Some(100))]).expect("reindex");
	}

	let mut txn = engine.flow_txn().deferred();
	let mut host = TxnHostContext::new(&mut txn, OP);
	assert_eq!(seal_queue(&mut host), vec![(500, vec![window_id(0)])]);
	assert_eq!(tumbling.earliest_seal(&mut host).expect("earliest"), Some(500));
}

#[test]
fn reindexing_leaves_exactly_one_seal_row_per_window_group() {
	// A group with two rows seals twice and is forgotten twice; a group with none never seals and leaks.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut host = TxnHostContext::new(&mut txn, OP);
	let mut tumbling = TumblingEngine::<u32, ByDateTime, SumAccumulator>::new(test_config());
	let groups = [0u32, 1, 2, 3];
	let opened: Vec<_> = groups.iter().map(|group| window_at(group, None, Some(500))).collect();
	tumbling.reindex_windows(&mut host, &opened).expect("reindex");
	tumbling.reindex_windows(
		&mut host,
		&[
			window_at(&0, Some(500), Some(700)),
			window_at(&1, Some(500), Some(300)),
			window_at(&2, Some(500), None),
		],
	)
	.expect("reindex");
	tumbling.reindex_windows(
		&mut host,
		&[window_at(&0, Some(700), Some(800)), window_at(&1, Some(300), Some(300))],
	)
	.expect("reindex");

	let sealed = tumbling.seal_due_within(&mut host, u64::MAX, usize::MAX).expect("seal");

	let mut rows: HashMap<GroupId, usize> = HashMap::new();
	for id in sealed {
		*rows.entry(id).or_default() += 1;
	}
	assert_eq!(rows, HashMap::from([(window_id(0), 1), (window_id(1), 1), (window_id(3), 1)]));
	assert!(seal_queue(&mut host).is_empty(), "a full pop must leave no seal row");
}

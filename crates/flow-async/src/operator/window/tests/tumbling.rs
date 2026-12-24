// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound};

use reifydb_codec::row::operator::state::decode;
use reifydb_flow_window::{
	coord::ByDateTime,
	engine::{
		WindowReindex,
		config::WindowEngineConfig,
		tumbling::{TumblingEngine, TumblingIndexEntry},
	},
	factory::coord::event_coord_at_millis,
};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::due::TumblingSealSuffix,
		state::{KeyspaceId, group::GroupId},
	},
	state::{timer::StateStore, typed::SuffixBytes},
};
use reifydb_testing::engine::TestEngine;
use reifydb_value::util::hash::Hash128;

use super::SumAccumulator;
use crate::{
	operator::host::TxnHostContext,
	transaction::{FlowTransaction, substrate::tests::persist, tests::FlowTxn},
};

const SEAL_BUDGET: usize = 256;

const OP: OperatorId = OperatorId(7);

fn test_config() -> WindowEngineConfig {
	WindowEngineConfig::builder().build()
}

fn sorted_ids(mut ids: Vec<GroupId>) -> Vec<GroupId> {
	ids.sort();
	ids
}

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
			(
				key.threshold.0,
				decode::<TumblingIndexEntry>(&row).expect("a seal row decodes").groups().to_vec(),
			)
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

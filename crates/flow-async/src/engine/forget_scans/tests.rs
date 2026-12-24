// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeSet, ops::Bound, sync::Arc};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{actors::flow::ForgetScanned, commit::tracker::WriteTracker};
use reifydb_flow_window::state::forget_pass::enqueue;
use reifydb_model::{
	common::{ChangeVersion, CommitVersion, TimeDomain},
	flow::{
		dag::FlowDag,
		operator::{FlowNode, OperatorDef},
	},
	interface::catalog::{
		flow::{FlowId, OperatorId},
		id::object::TableId,
	},
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId, range::managed_key_in},
	state::timer::StateStore,
};
use reifydb_runtime::context::{RuntimeContext, spawner::Spawner};
use reifydb_testing::engine::TestEngine;
use reifydb_value::{
	factory::time::at_millis,
	util::hash::Hash128,
	value::{datetime::DateTime, duration::Duration},
};

use super::{FORGET_SCAN_GROUPS, ForgetScanRequest, ForgetScans};
use crate::{
	engine::FlowEngineInner,
	operator::{
		host::TxnHostContext,
		metrics::OperatorMetricsRegistry,
		provider::EmptyOperatorProvider,
		state::{due::managed_latest_key, tests::whole_keyspace},
	},
	transaction::{
		FlowTransaction,
		deferred::DeferredTransaction,
		operator_queue::OperatorQueueExtension,
		source_watermark::SourceWatermarks,
		state::{StateExtension, StateRange},
		substrate::{FlowSubstrate, tests::persist},
		tests::FlowTxn,
	},
};

const FLOW: FlowId = FlowId(1);
const OP: OperatorId = OperatorId(1);
const FORGET: Duration = Duration::from_seconds_const(2);

fn group(n: u128) -> GroupId {
	GroupId::hashed(Hash128(n))
}

fn managed_key(group: GroupId, name: &[u8]) -> GroupStateKey {
	managed_key_in(group, name).expect("a fixture id fits the keyspace").into()
}

fn open(engine: &TestEngine) -> DeferredTransaction {
	engine.flow_txn().at(CommitVersion(7)).deferred()
}

fn commit(engine: &TestEngine, mut txn: DeferredTransaction) {
	persist(&engine.inner().operator_state(), &txn.take_pending());
}

fn write(txn: &mut DeferredTransaction, scans: &mut ForgetScans, group: GroupId, name: &[u8], millis: i64) {
	txn.set_batch_time(Some(DateTime::from_millis(millis)));
	TxnHostContext::with_forget(txn, OP, Some(FORGET))
		.with_scans(scans)
		.state_set(vec![(managed_key(group, name), EncodedPodRow::new(&[1]))])
		.unwrap();
}

fn expired(engine: &TestEngine, groups: &[GroupId]) {
	// Mirrors a fired pass: the due row is popped and the group sits in the durable forget queue.
	let mut txn = open(engine);
	let mut idle = ForgetScans::default();
	txn.set_batch_time(Some(DateTime::from_millis(1_000)));
	let rows = groups.iter().map(|group| (managed_key(*group, b"k"), EncodedPodRow::new(&[1]))).collect();
	TxnHostContext::with_forget(&mut txn, OP, Some(FORGET)).with_scans(&mut idle).state_set(rows).unwrap();
	let queue = KeyspaceId::OPERATOR_QUEUE_CUSTOM_MANAGED_DUE;
	let dues: Vec<EncodedKey> = txn
		.operator_queue_peek(OP, queue, Bound::Unbounded, usize::MAX)
		.into_iter()
		.map(|(key, _)| key)
		.collect();
	txn.operator_queue_remove(OP, queue, &dues);
	enqueue(&mut TxnHostContext::with_forget(&mut txn, OP, Some(FORGET)), groups).unwrap();
	commit(engine, txn);
}

fn request(engine: &TestEngine, scans: &mut ForgetScans) -> Option<ForgetScanRequest> {
	scans.request(&engine.inner().operator_state(), &[OP]).unwrap()
}

fn answer(request: &ForgetScanRequest) -> ForgetScanned {
	ForgetScanned {
		operator: request.operator,
		whole: request.groups.clone(),
		rows: request
			.groups
			.iter()
			.map(|group| (managed_key(*group, b"k"), EncodedPodRow::new(&[1])))
			.collect(),
	}
}

fn managed_rows(engine: &TestEngine, group: GroupId) -> usize {
	open(engine)
		.state_range(OP, StateRange::forward(whole_keyspace(group, KeyspaceId::CUSTOM_MANAGED), "test"))
		.unwrap()
		.items
		.len()
}

fn queued(engine: &TestEngine) -> usize {
	open(engine).operator_queue_peek(OP, KeyspaceId::OPERATOR_QUEUE_FORGET_PASS, Bound::Unbounded, usize::MAX).len()
}

fn has_latest(engine: &TestEngine, group: GroupId) -> bool {
	let mut txn = open(engine);
	TxnHostContext::with_forget(&mut txn, OP, None)
		.state_get(&[managed_latest_key(group)])
		.unwrap()
		.pop()
		.flatten()
		.is_some()
}

#[test]
fn an_answer_frees_the_group_its_latest_row_and_its_queue_row() {
	// Without the queue row going too, the same group is scanned again forever.
	let engine = TestEngine::new();
	let mut scans = ForgetScans::default();
	expired(&engine, &[group(1)]);

	let asked = request(&engine, &mut scans).expect("an expired group must be asked for");
	assert_eq!(asked.operator, OP);
	assert_eq!(asked.groups, vec![group(1)]);
	scans.accept(answer(&asked));
	let mut txn = open(&engine);
	assert_eq!(scans.apply(&mut txn).unwrap(), 1);
	commit(&engine, txn);

	assert_eq!(managed_rows(&engine, group(1)), 0);
	assert!(!has_latest(&engine, group(1)), "a latest row left behind leaks one row per group");
	assert_eq!(queued(&engine), 0);
	assert!(request(&engine, &mut scans).is_none());
}

#[test]
fn a_late_write_that_leaves_the_due_unchanged_still_keeps_the_group() {
	// The due is the later of old and new, so comparing dues would miss this write and lose its row.
	let engine = TestEngine::new();
	let mut scans = ForgetScans::default();
	expired(&engine, &[group(1), group(2)]);
	let asked = request(&engine, &mut scans).unwrap();

	let mut txn = open(&engine);
	write(&mut txn, &mut scans, group(1), b"late", 500);
	commit(&engine, txn);
	scans.accept(answer(&asked));
	let mut txn = open(&engine);
	scans.apply(&mut txn).unwrap();
	commit(&engine, txn);

	assert_eq!(managed_rows(&engine, group(1)), 2, "a group written during its scan must lose nothing");
	assert!(has_latest(&engine, group(1)));
	assert_eq!(managed_rows(&engine, group(2)), 0, "the untouched group of the same scan must still go");
}

#[test]
fn a_write_after_the_answer_but_before_the_delete_still_keeps_the_group() {
	// Without the cancel reaching an answer already held, the delete removes a row just written.
	let engine = TestEngine::new();
	let mut scans = ForgetScans::default();
	expired(&engine, &[group(1)]);
	let asked = request(&engine, &mut scans).unwrap();
	scans.accept(answer(&asked));

	let mut txn = open(&engine);
	write(&mut txn, &mut scans, group(1), b"late", 9_000);
	scans.apply(&mut txn).unwrap();
	commit(&engine, txn);

	assert_eq!(managed_rows(&engine, group(1)), 2);
}

#[test]
fn a_group_that_came_back_and_expired_again_is_not_finished_by_the_old_answer() {
	// The old answer never saw the second row, so finishing on it would leave that row stored for good.
	let engine = TestEngine::new();
	let mut scans = ForgetScans::default();
	expired(&engine, &[group(1)]);
	let old = request(&engine, &mut scans).unwrap();
	let mut txn = open(&engine);
	write(&mut txn, &mut scans, group(1), b"late", 500);
	commit(&engine, txn);
	expired(&engine, &[group(1)]);

	scans.accept(answer(&old));
	let mut txn = open(&engine);
	scans.apply(&mut txn).unwrap();
	commit(&engine, txn);

	assert_eq!(queued(&engine), 1, "the group must stay queued until a scan that saw both rows");
	assert_eq!(request(&engine, &mut scans).map(|again| again.groups), Some(vec![group(1)]));
}

#[test]
fn a_delete_whose_commit_fails_is_asked_for_again() {
	// The answer is spent in memory, so without the durable queue row the group would never be freed.
	let engine = TestEngine::new();
	let mut scans = ForgetScans::default();
	expired(&engine, &[group(1)]);
	let asked = request(&engine, &mut scans).unwrap();
	scans.accept(answer(&asked));
	let mut dropped = open(&engine);
	scans.apply(&mut dropped).unwrap();
	drop(dropped);

	assert_eq!(managed_rows(&engine, group(1)), 1);
	assert_eq!(request(&engine, &mut scans).map(|again| again.groups), Some(vec![group(1)]));
}

#[test]
fn a_restart_during_a_scan_asks_for_the_group_again() {
	// The marks live in memory only, so a fresh start must find its work in the durable queue.
	let engine = TestEngine::new();
	expired(&engine, &[group(1)]);
	assert!(request(&engine, &mut ForgetScans::default()).is_some());

	assert_eq!(request(&engine, &mut ForgetScans::default()).map(|again| again.groups), Some(vec![group(1)]));
}

#[test]
fn one_scan_is_out_at_a_time_and_names_at_most_a_batch() {
	// Without the bound a slow scanner lets requests and their answers pile up in memory.
	let engine = TestEngine::new();
	let mut scans = ForgetScans::default();
	let groups: Vec<GroupId> = (1..=FORGET_SCAN_GROUPS as u128 + 1).map(group).collect();
	expired(&engine, &groups);

	let first = request(&engine, &mut scans).unwrap();
	assert_eq!(first.groups.len(), FORGET_SCAN_GROUPS);
	assert!(request(&engine, &mut scans).is_none(), "a second scan must wait for the first answer");
	scans.accept(answer(&first));
	assert!(request(&engine, &mut scans).is_none(), "a held answer must be deleted before the next scan");
	let mut txn = open(&engine);
	scans.apply(&mut txn).unwrap();
	commit(&engine, txn);

	let second = request(&engine, &mut scans).unwrap();
	let asked: BTreeSet<GroupId> = first.groups.into_iter().chain(second.groups).collect();
	assert_eq!(asked, groups.into_iter().collect());
}

#[test]
fn a_group_scanned_only_in_part_loses_its_rows_but_stays_queued() {
	// Finishing a cut group would orphan every row past the cut.
	let engine = TestEngine::new();
	let mut scans = ForgetScans::default();
	expired(&engine, &[group(1)]);
	let asked = request(&engine, &mut scans).unwrap();
	scans.accept(ForgetScanned {
		whole: Vec::new(),
		..answer(&asked)
	});
	let mut txn = open(&engine);
	scans.apply(&mut txn).unwrap();
	commit(&engine, txn);

	assert_eq!(managed_rows(&engine, group(1)), 0);
	assert_eq!(queued(&engine), 1);
}

#[test]
fn a_data_commit_applies_a_held_answer() {
	// A flow that is always behind gets no tick, so state would grow without bound if only ticks deleted.
	let engine = TestEngine::new();
	expired(&engine, &[group(1)]);
	let mut inner = FlowEngineInner::new(
		engine.catalog(),
		engine.executor().routines.clone(),
		RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
		Arc::new(EmptyOperatorProvider),
		FlowSubstrate::with_dictionary(
			engine.inner().dictionary_allocators(),
			engine.inner().operator_state(),
			WriteTracker::detached(),
		),
		OperatorMetricsRegistry::new(),
	);
	let mut builder = FlowDag::builder(FLOW);
	builder.add_node(FlowNode::new(
		OP,
		OperatorDef::SourceTable {
			table: TableId::persistent(1),
			time_domain: TimeDomain::Event,
		},
	));
	let flow = builder.build();
	inner.source_domains.insert((FLOW, OP), TimeDomain::Event);
	let asked = request(&engine, &mut inner.forget_scans).unwrap();
	inner.accept_forget_scan(answer(&asked));

	let mut txn = open(&engine);
	SourceWatermarks::advance(OP, &mut txn, at_millis(10_000)).unwrap();
	inner.dispatch_event_timers(&mut txn, &flow, ChangeVersion::from(CommitVersion(7)), flow.topological_order())
		.unwrap();
	commit(&engine, txn);

	assert_eq!(managed_rows(&engine, group(1)), 0);
}

#[test]
fn a_group_written_while_it_waits_in_the_queue_is_not_asked_for() {
	// A group left in the queue after it came back is scanned next, and its new row is deleted.
	let engine = TestEngine::new();
	let mut scans = ForgetScans::default();
	expired(&engine, &[group(1), group(2)]);

	let mut txn = open(&engine);
	write(&mut txn, &mut scans, group(1), b"late", 500);
	commit(&engine, txn);

	assert_eq!(request(&engine, &mut scans).map(|asked| asked.groups), Some(vec![group(2)]));
}

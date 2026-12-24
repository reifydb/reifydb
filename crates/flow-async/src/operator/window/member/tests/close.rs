// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, slice::from_ref, sync::Arc};

use reifydb_core::{actors::flow::CellsScanned, commit::tracker::WriteTracker};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion, TimeDomain},
	flow::{
		dag::FlowDag,
		operator::{FlowNode, OperatorDef},
	},
	interface::{
		catalog::{flow::FlowId, id::object::TableId},
		change::Diff,
	},
	key::{
		any::TaggedKey,
		operator::state::{KeyspaceId, group::GroupId, mask::KeyspaceMask},
	},
	state::timer::{ScannedCell, StateStore},
};
use reifydb_runtime::context::{RuntimeContext, spawner::Spawner};
use reifydb_testing::engine::TestEngine;
use reifydb_value::factory::time::at_millis;

use super::{
	NODE, SIZES, STATES, advance, apply, change, group_window, hex, insert, keyspace_of, remove, single_window,
	targets, txn_at, update,
};
use crate::{
	engine::{FlowEngineInner, cell_scans::CellScanRequest},
	operator::{
		host::TxnHostContext, metrics::OperatorMetricsRegistry, provider::EmptyOperatorProvider,
		state::tests::scan_operator,
	},
	transaction::{
		FlowTransaction,
		deferred::DeferredTransaction,
		operator_queue::OperatorQueueExtension,
		source_watermark::SourceWatermarks,
		substrate::{FlowSubstrate, tests::persist},
	},
};

const FLOW: FlowId = FlowId(1);
const HOUR_CLOSED: i64 = 3_601_000;
const NEXT_HOUR: i64 = 3_700_000;

struct Bench<'a> {
	engine: &'a TestEngine,
	inner: FlowEngineInner,
	flow: FlowDag,
	watermark: i64,
}

impl<'a> Bench<'a> {
	fn new(engine: &'a TestEngine, scanner: bool) -> Self {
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
			NODE,
			OperatorDef::SourceTable {
				table: TableId::persistent(1),
				time_domain: TimeDomain::Event,
			},
		));
		inner.source_domains.insert((FLOW, NODE), TimeDomain::Event);
		inner.insert_operator(FLOW, NODE, Box::new(group_window()));
		inner.scan_expired_rows(scanner);
		Self {
			engine,
			inner,
			flow: builder.build(),
			watermark: 0,
		}
	}

	fn open(&self) -> DeferredTransaction {
		let mut txn = txn_at(self.engine, 1);
		txn.set_flow_watermark(at_millis(self.watermark));
		txn
	}

	fn commit(&mut self, mut txn: DeferredTransaction) {
		let pending = txn.take_pending();
		self.inner.drop_written_rows(&pending);
		persist(&self.engine.inner().operator_state(), &pending);
	}

	fn trade(&mut self, txn: &mut DeferredTransaction, step: usize, diffs: Vec<Diff>) -> Vec<Vec<Diff>> {
		let operator = self.inner.operators.get_mut(&(FLOW, NODE)).expect("the window is registered");
		let mut host = TxnHostContext::new(txn, NODE).with_member_states(operator.member_states());
		targets(operator.apply(&mut host, change(NODE, step, diffs)).expect("the batch applies"))
	}

	fn traded(&mut self, step: usize, diffs: Vec<Diff>) -> Vec<Vec<Diff>> {
		let mut txn = self.open();
		let emitted = self.trade(&mut txn, step, diffs);
		self.commit(txn);
		emitted
	}

	fn fire(&mut self, txn: &mut DeferredTransaction, watermark: i64) {
		self.watermark = watermark;
		SourceWatermarks::advance(NODE, txn, at_millis(watermark)).expect("the watermark advances");
		self.inner
			.dispatch_due_timers(
				txn,
				&self.flow,
				ChangeVersion::from(CommitVersion(7)),
				self.flow.topological_order(),
			)
			.expect("the due timers fire");
	}

	fn fired(&mut self, watermark: i64) {
		let mut txn = self.open();
		self.fire(&mut txn, watermark);
		self.commit(txn);
	}

	fn request(&mut self) -> Option<CellScanRequest> {
		self.inner.request_cell_scan().expect("the cell close queue reads")
	}

	fn scan(&self, request: &CellScanRequest) -> CellsScanned {
		let mut txn = self.open();
		let cells = request
			.groups
			.iter()
			.map(|group| ScannedCell {
				group: *group,
				rows: TxnHostContext::new(&mut txn, NODE)
					.group_sweep(
						from_ref(group),
						usize::MAX,
						KeyspaceMask::of([KeyspaceId::WINDOW_CELL]),
					)
					.expect("the scan reads")
					.rows,
			})
			.collect();
		CellsScanned {
			operator: request.operator,
			cells,
		}
	}

	fn cells(&self) -> Vec<(GroupId, String)> {
		let mut txn = self.open();
		cells_in(&mut txn)
	}

	fn queued(&self) -> usize {
		self.open()
			.operator_queue_peek(NODE, KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE, Bound::Unbounded, usize::MAX)
			.len()
	}

	fn cell_reads(&mut self, watermark: i64) -> u64 {
		let mut txn = self.open();
		txn.take_read_totals();
		self.fire(&mut txn, watermark);
		let reads = txn.take_read_totals().get(&NODE).map_or(0, |totals| totals.page_requests);
		self.commit(txn);
		reads
	}
}

fn cells_in(txn: &mut DeferredTransaction) -> Vec<(GroupId, String)> {
	let mut cells: Vec<(GroupId, String)> = scan_operator(txn, NODE)
		.iter()
		.filter(|row| keyspace_of(&row.key) == Some(KeyspaceId::WINDOW_CELL))
		.map(|row| {
			let TaggedKey::OperatorState(key) = &row.key else {
				panic!("an operator scan must return operator state keys");
			};
			(key.group, hex(row.bytes.as_slice()))
		})
		.collect();
	cells.sort();
	cells
}

fn stopped(engine: &TestEngine, scanner: bool) -> Bench<'_> {
	let mut bench = Bench::new(engine, scanner);
	bench.traded(0, vec![insert(1, 1, 500, 10)]);
	bench.traded(1, vec![insert(2, 2, 1_500, 5)]);
	assert_eq!(bench.cells().len(), 2, "precondition: one cell per pair");
	bench
}

fn holds(cells: &[(GroupId, String)], group: GroupId) -> bool {
	cells.iter().any(|(held, _)| *held == group)
}

#[test]
fn the_longest_seal_reads_no_cell_in_the_commit() {
	// Fails when the seal or the close timer sweeps the node's cells: the commit waits for the disk again.
	let engine = TestEngine::new();
	let mut bench = stopped(&engine, true);

	assert_eq!(bench.cell_reads(HOUR_CLOSED), 0, "with a scanner no commit may read a cell to close it");

	assert_eq!(bench.queued(), 2, "both pairs must wait in the queue for the scan");
	assert_eq!(bench.cells().len(), 2, "no cell may go before the scan looked inside");

	let engine = TestEngine::new();
	let mut bare = stopped(&engine, false);
	assert!(
		bare.cell_reads(HOUR_CLOSED) > 0,
		"without a scanner the commit reads them, or this test counts nothing"
	);
	assert!(bare.cells().is_empty(), "without a scanner the stopped cells must still go");
}

#[test]
fn an_answer_deletes_the_cells_of_stopped_pairs() {
	// Fails when a queued pair is finished without its cell, or a trading pair's cell is touched.
	let engine = TestEngine::new();
	let mut bench = stopped(&engine, true);
	bench.traded(2, vec![insert(3, 3, 600, 1)]);
	bench.traded(3, vec![insert(4, 3, NEXT_HOUR, 1)]);
	bench.fired(HOUR_CLOSED);
	let before = bench.cells();

	let request = bench.request().expect("the queued pairs must be asked for");
	assert_eq!(request.operator, NODE);
	assert_eq!(request.groups.len(), 3);
	let scanned = bench.scan(&request);
	bench.inner.accept_cell_scan(scanned);
	bench.fired(HOUR_CLOSED);

	let after = bench.cells();
	assert_eq!(after.len(), 1, "both stopped pairs must lose their cell");
	assert!(before.contains(&after[0]), "the trading pair must keep its cell byte for byte");
	assert_eq!(bench.queued(), 0, "a finished pair left queued is scanned forever");
	bench.fired(HOUR_CLOSED);
	assert_eq!(bench.request(), None);
}

#[test]
fn a_pair_that_trades_before_the_answer_keeps_its_cell() {
	// Fails when the old answer is trusted: it never saw the new window, so the close deletes it.
	let engine = TestEngine::new();
	let mut bench = stopped(&engine, true);
	bench.fired(HOUR_CLOSED);
	let request = bench.request().expect("the queued pairs must be asked for");
	let scanned = bench.scan(&request);

	bench.traded(2, vec![insert(3, 1, NEXT_HOUR, 1)]);
	let traded = bench.cells();
	bench.inner.accept_cell_scan(scanned);
	bench.fired(HOUR_CLOSED);

	let after = bench.cells();
	assert_eq!(after.len(), 1, "the pair that stopped must still go");
	assert!(traded.contains(&after[0]), "the pair that traded must keep the cell it wrote");
	assert_eq!(bench.queued(), 1, "the pair that traded must stay queued");
	bench.fired(HOUR_CLOSED);
	assert_eq!(bench.request().map(|again| again.groups), Some(vec![after[0].0]), "and is scanned again");
}

#[test]
fn a_pair_that_trades_between_the_answer_and_the_delete_keeps_its_cell() {
	// Fails when only committed writes are checked: this trade sits in the same transaction as the delete.
	let engine = TestEngine::new();
	let mut bench = stopped(&engine, true);
	bench.fired(HOUR_CLOSED);
	let request = bench.request().expect("the queued pairs must be asked for");
	let scanned = bench.scan(&request);
	bench.inner.accept_cell_scan(scanned);

	let mut txn = bench.open();
	bench.trade(&mut txn, 2, vec![insert(3, 1, NEXT_HOUR, 1)]);
	let traded = cells_in(&mut txn);
	bench.fire(&mut txn, HOUR_CLOSED);
	bench.commit(txn);

	let after = bench.cells();
	assert_eq!(after.len(), 1, "the pair that stopped must still go");
	assert!(traded.contains(&after[0]), "the pair that traded must keep the cell it wrote");
	assert_eq!(bench.queued(), 1, "the pair that traded must stay queued");
}

#[test]
fn a_pair_that_trades_in_its_own_commit_after_the_answer_keeps_its_cell() {
	// Fails when an accepted answer is not checked against later commits: the close deletes the new window.
	let engine = TestEngine::new();
	let mut bench = stopped(&engine, true);
	bench.fired(HOUR_CLOSED);
	let request = bench.request().expect("the queued pairs must be asked for");
	let scanned = bench.scan(&request);
	bench.inner.accept_cell_scan(scanned);

	bench.traded(2, vec![insert(3, 1, NEXT_HOUR, 1)]);
	let traded = bench.cells();
	bench.fired(HOUR_CLOSED);

	let after = bench.cells();
	assert_eq!(after.len(), 1, "the pair that stopped must still go");
	assert!(traded.contains(&after[0]), "the pair that traded must keep the cell it wrote");
	assert_eq!(bench.queued(), 1, "the pair that traded must stay queued");
}

#[test]
fn a_delete_whose_commit_fails_is_asked_for_again() {
	// Fails when the answer alone finishes a pair: it is spent in memory, so the cell would stay for good.
	let engine = TestEngine::new();
	let mut bench = stopped(&engine, true);
	bench.fired(HOUR_CLOSED);
	let request = bench.request().expect("the queued pairs must be asked for");
	let scanned = bench.scan(&request);
	bench.inner.accept_cell_scan(scanned);

	let mut dropped = bench.open();
	bench.fire(&mut dropped, HOUR_CLOSED);
	assert!(cells_in(&mut dropped).is_empty(), "precondition: the lost commit held the deletes");
	drop(dropped);

	assert_eq!(bench.cells().len(), 2);
	bench.fired(HOUR_CLOSED);
	assert_eq!(bench.request(), Some(request));
}

#[test]
fn a_restart_during_a_scan_asks_for_the_pairs_again() {
	// Fails when the work lives in memory only: after a restart nobody would ever close these cells.
	let engine = TestEngine::new();
	let mut bench = stopped(&engine, true);
	bench.fired(HOUR_CLOSED);
	let request = bench.request().expect("the queued pairs must be asked for");
	drop(bench);

	let mut restarted = Bench::new(&engine, true);
	restarted.fired(HOUR_CLOSED);
	assert_eq!(restarted.request(), Some(request));
}

#[test]
fn a_cut_scan_deletes_only_the_cells_it_read() {
	// Fails when an unanswered pair counts as a pair without a cell: it leaves the queue and its cell stays.
	let engine = TestEngine::new();
	let mut bench = stopped(&engine, true);
	bench.fired(HOUR_CLOSED);
	let request = bench.request().expect("the queued pairs must be asked for");
	let mut scanned = bench.scan(&request);
	let unread = scanned.cells.pop().expect("the scan holds two pairs").group;
	bench.inner.accept_cell_scan(scanned);
	bench.fired(HOUR_CLOSED);

	let after = bench.cells();
	assert_eq!(after.len(), 1);
	assert!(holds(&after, unread), "the pair the scan never reached must keep its cell");
	assert_eq!(bench.queued(), 1);
	bench.fired(HOUR_CLOSED);
	assert_eq!(bench.request().map(|again| again.groups), Some(vec![unread]));
}

#[test]
fn a_scanned_close_emits_what_single_windows_emit() {
	// Fails when a close drops an open window or lets a closed one reopen: a member's total or row differs.
	let engine = TestEngine::new();
	let mut bench = Bench::new(&engine, true);
	let singles = [TestEngine::new(), TestEngine::new(), TestEngine::new()];
	let mut alone: Vec<_> = STATES
		.into_iter()
		.zip(SIZES)
		.zip(&singles)
		.map(|((state, size), engine)| (txn_at(engine, 1), single_window(state.0, size)))
		.collect();
	let batches = [
		(0, vec![insert(1, 1, 500, 10), insert(2, 2, 1_500, 5)]),
		(0, vec![update(1, 1, 500, 10, 12)]),
		(0, vec![insert(3, 3, 1_600, 7)]),
		(70_000, vec![insert(4, 3, NEXT_HOUR, 4)]),
		(HOUR_CLOSED, vec![insert(5, 1, 900, 99)]),
		(HOUR_CLOSED, vec![insert(6, 1, NEXT_HOUR + 100, 3)]),
		(HOUR_CLOSED, vec![update(4, 3, NEXT_HOUR, 4, 6)]),
		(HOUR_CLOSED, vec![remove(6, 1, NEXT_HOUR + 100, 3)]),
	];
	let mut compared = 0;
	let mut closed = 0;

	for (step, (watermark, diffs)) in batches.into_iter().enumerate() {
		bench.fired(watermark);
		if let Some(request) = bench.request() {
			let scanned = bench.scan(&request);
			let before = bench.cells().len();
			bench.inner.accept_cell_scan(scanned);
			bench.fired(watermark);
			closed += before - bench.cells().len();
		}
		let grouped = bench.traded(step, diffs.clone());
		for (member, (txn, operator)) in alone.iter_mut().enumerate() {
			advance(txn, operator, watermark);
			txn.set_batch_time(Some(at_millis(1)));
			let single = apply(txn, operator, step, diffs.clone()).target(0);
			assert_eq!(grouped[member], single, "step {step}, member {member}");
			compared += single.len();
		}
	}

	assert_eq!(closed, 2, "the scan must close the cells of both pairs that stopped");
	assert!(compared > 0, "the steps must emit rows to compare");
}

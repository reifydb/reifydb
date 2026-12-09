// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! The lease timeout task is the only clock that invalidates a lease. Everything here is about what a
//! worker that never comes back costs: the item must come back, exactly one loss must be recorded
//! for it, that loss must count against the retry budget, and a lease that is still alive - or was
//! extended, or was already acked - must survive the sweep untouched.

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use arrow_array::RecordBatch;
use std::sync::Arc;

use reifydb_codec::frame::Frame;
use reifydb_codec::row::{pod::EncodedPodRow, queue_attempt::EncodedQueueAttemptRow};
use reifydb_core::{
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			id::buffer::QueueId,
			queue::{
				AttemptOutcome, Queue, QueueAttemptRecord, QueueItemState, QueueItemStatus,
				QueuePartitionCounters, decode_queue_attempt, decode_queue_item_state,
				decode_queue_partition_counters, encode_queue_attempt,
			},
		},
		store::{SingleVersionGet, SingleVersionRange},
	},
	key::{
		any::TaggedKey,
		queue::{QueueAttemptKey, QueueItemStateKey, QueuePartitionKey},
	},
	lifecycle::{metrics::LifecycleMetrics, progress::Progress, task::LifecycleTask},
};
use reifydb_engine::engine::StandardEngine;
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_sub_lifecycle::{plane::LifecyclePlane, queue::lease_timeout::QueueLeaseTimeoutTask};
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::value::{Value, identity::IdentityId, row_number::RowNumber};

const ONE_PARTITION: &str = "CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retry: { attempts: 2 } }";

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn engine_with_queue(declaration: &str) -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin(declaration);
	t
}

fn lease_timeout(t: &TestEngine) -> QueueLeaseTimeoutTask {
	let engine: &StandardEngine = t.inner();
	QueueLeaseTimeoutTask::new(
		engine.clone(),
		LifecyclePlane::for_engine(engine, LifecycleMetrics::new()),
		engine.clock().clone(),
		Arc::new(engine.catalog()) as Arc<dyn GetConfig>,
	)
}

fn queue_id(t: &TestEngine, name: &str) -> QueueId {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
	catalog.find_queue_by_name(&mut txn, namespace.id(), name).unwrap().unwrap().id
}

fn states(t: &TestEngine, queue: QueueId) -> Vec<QueueItemState> {
	let store = t.inner().single().read_store();
	SingleVersionRange::range_batch(&store, &system_ctx(), QueueItemStateKey::queue_scan(queue).encode(), 1024)
		.unwrap()
		.items
		.iter()
		.map(|item| decode_queue_item_state(EncodedPodRow::view(&item.bytes)).unwrap())
		.collect()
}

fn state_of(t: &TestEngine, queue: QueueId) -> QueueItemState {
	states(t, queue).into_iter().next().expect("the queue must hold exactly one item")
}

fn counters(t: &TestEngine, queue: QueueId) -> QueuePartitionCounters {
	let store = t.inner().single().read_store();
	SingleVersionGet::get(&store, &system_ctx(), &[QueuePartitionKey::encoded(queue, Queue::UNPARTITIONED)])
		.unwrap()
		.pop()
		.flatten()
		.map(|stored| decode_queue_partition_counters(EncodedPodRow::view(&stored.bytes)))
		.unwrap_or_default()
}

fn attempts(t: &TestEngine, queue: QueueId) -> Vec<(QueueAttemptKey, QueueAttemptRecord)> {
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let stream = txn.range(QueueAttemptKey::queue_scan(queue), RangeScope::All, 1024).unwrap();

	let mut out = Vec::new();
	for item in stream {
		let item = item.unwrap();
		out.push((
			match item.key {
				TaggedKey::QueueAttempt(key) => key,
				other => panic!("queue attempt scan yielded {other:?}"),
			},
			decode_queue_attempt(EncodedQueueAttemptRow::view(&item.bytes)).unwrap(),
		));
	}
	out
}

fn token_of(frames: &[Frame]) -> String {
	let frame = frames.first().expect("claim must return a frame");
	assert_eq!(frame.row_count(), 1, "expected exactly one claimed item");
	match frame_column(&frame, "token").expect("the token column reads").unwrap().get_value(0) {
		Value::Utf8(t) => t,
		other => panic!("token must be Utf8, got {other:?}"),
	}
}

fn claim_one(t: &TestEngine, worker: &str, lease_seconds: u64) -> String {
	token_of(&t.command(&format!(
		r#"CALL queue::claim("{worker}", "test::jobs", 1, duration::seconds({lease_seconds}))"#
	)))
}

fn claimable(t: &TestEngine) -> usize {
	TestEngine::row_count(&t.command(r#"CALL queue::claim("probe", "test::jobs", 10, duration::seconds(30))"#))
}

fn plant_attempt(t: &TestEngine, queue: QueueId, row: u64, attempt: u32, record: QueueAttemptRecord) {
	let mut txn = t.inner().begin_command(IdentityId::system()).unwrap();
	txn.set(vec![(
		QueueAttemptKey::new(queue, RowNumber(row), attempt).into(),
		encode_queue_attempt(&record).into(),
	)])
	.unwrap();
	txn.commit().unwrap();
}

#[test]
fn test_an_expired_lease_comes_back_with_exactly_one_lost_attempt() {
	// A worker that dies mid-task is the failure the whole lease timeout exists for. The item must return
	// to the ready set, and the loss must be on the record: without it the next timeout could not tell
	// a first loss from a repeat, and the retry budget would never be charged for the dead worker.
	let t = engine_with_queue(ONE_PARTITION);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	claim_one(&t, "doomed", 30);

	t.mock_clock().set_millis(31_000);
	assert_eq!(lease_timeout(&t).run_slice(), Progress::Exhausted);

	let state = state_of(&t, queue);
	assert_eq!(state.status, QueueItemStatus::Ready, "an expired lease must return the item");
	assert_eq!(state.lease_deadline, None, "the dead worker's lease must be cleared");
	assert_eq!(state.attempt, 1, "the attempt counter is history and must not rewind");

	let recorded = attempts(&t, queue);
	assert_eq!(recorded.len(), 1, "exactly one loss for one expired lease");
	assert!(recorded[0].1.lost);
	assert_eq!(recorded[0].0.attempt, 1);

	assert_eq!(counters(&t, queue).in_flight, 0);
	assert_eq!(counters(&t, queue).depth, 1);
}

#[test]
fn test_a_timed_out_item_waits_out_its_backoff_before_redelivery() {
	// Redelivering instantly would let a task that kills its worker take the next worker down at
	// full speed. The lease timeout's requeue goes through the same backoff curve an err-ack does.
	let t = engine_with_queue(ONE_PARTITION);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	claim_one(&t, "doomed", 30);

	t.mock_clock().set_millis(31_000);
	lease_timeout(&t).run_slice();

	assert_eq!(
		state_of(&t, queue).backoff_until.map(|b| b.to_nanos()),
		Some(41_000_000_000),
		"the default 10s backoff runs from the timeout, not from the original claim"
	);
	assert_eq!(claimable(&t), 0, "the item is ready but not yet due");

	t.mock_clock().set_millis(41_000);
	assert_eq!(claimable(&t), 1, "once the backoff elapses the item is deliverable again");
}

#[test]
fn test_lost_attempts_spend_the_retry_budget() {
	// A black-holing endpoint that kills every worker must eventually stop being retried. If
	// lost attempts did not count, an item that never produces an ack would cycle forever and the
	// dead state would be unreachable for exactly the failure mode that needs it most.
	let t = engine_with_queue(ONE_PARTITION);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");

	claim_one(&t, "doomed-1", 30);
	t.mock_clock().set_millis(31_000);
	lease_timeout(&t).run_slice();
	assert_eq!(state_of(&t, queue).status, QueueItemStatus::Ready, "attempt 1 of 2 is recoverable");

	t.mock_clock().set_millis(41_000);
	claim_one(&t, "doomed-2", 30);
	t.mock_clock().set_millis(72_000);
	lease_timeout(&t).run_slice();

	assert_eq!(state_of(&t, queue).status, QueueItemStatus::Dead, "two lost attempts spend a budget of 2");
	assert_eq!(attempts(&t, queue).len(), 2);
	assert_eq!(claimable(&t), 0);
	assert_eq!(counters(&t, queue).in_flight, 0);
}

#[test]
fn test_a_live_lease_is_left_alone() {
	// The lease timeout scans every item state, not just expired ones. Timing out on the wrong side of the
	// deadline comparison would hand a working worker's item to a second worker.
	let t = engine_with_queue(ONE_PARTITION);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	claim_one(&t, "alive", 30);

	t.mock_clock().set_millis(29_999);
	assert_eq!(lease_timeout(&t).run_slice(), Progress::Exhausted);

	assert_eq!(state_of(&t, queue).status, QueueItemStatus::Leased, "a lease is live right up to its deadline");
	assert_eq!(attempts(&t, queue).len(), 0, "no loss may be recorded for a lease that never expired");
	assert_eq!(counters(&t, queue).in_flight, 1);
}

#[test]
fn test_an_extended_lease_survives_a_concurrent_sweep() {
	// The lease timeout's scan is advisory and unlocked, so a worker can extend between the scan and the
	// compare-and-set. Guarding only on (leased, attempt) would let the lease timeout steal an item from a
	// worker that is demonstrably alive - the exact race queue::extend exists to prevent.
	let t = engine_with_queue(ONE_PARTITION);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	let token = claim_one(&t, "slow", 30);

	t.mock_clock().set_millis(31_000);
	t.command(&format!(r#"CALL queue::extend("{token}", duration::seconds(60))"#));
	assert_eq!(lease_timeout(&t).run_slice(), Progress::Exhausted);

	let state = state_of(&t, queue);
	assert_eq!(state.status, QueueItemStatus::Leased, "the extended lease must survive the sweep");
	assert_eq!(state.lease_deadline.map(|d| d.to_nanos()), Some(91_000_000_000));
	assert_eq!(attempts(&t, queue).len(), 0, "an extended lease is not a loss");
}

#[test]
fn test_an_already_acked_item_is_healed_rather_than_marked_lost() {
	// The crash window between a durable ack and its state transition. The outcome the worker
	// reported is on disk, so the lease timeout must finish that ack's job. Recording a loss instead would
	// re-run work the worker already completed - the one thing an at-least-once queue must not do
	// when it has the evidence in hand.
	let t = engine_with_queue(ONE_PARTITION);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	claim_one(&t, "w1", 30);

	plant_attempt(
		&t,
		queue,
		1,
		1,
		QueueAttemptRecord {
			worker: "w1".to_string(),
			outcome: AttemptOutcome::Ok,
			response: None,
			finished_at: t.mock_clock().now(),
			lost: false,
			anomaly: None,
		},
	);

	t.mock_clock().set_millis(31_000);
	lease_timeout(&t).run_slice();

	assert_eq!(state_of(&t, queue).status, QueueItemStatus::Done, "the recorded ok outcome decides the transition");
	let recorded = attempts(&t, queue);
	assert_eq!(recorded.len(), 1, "the lease timeout must not add a loss on top of a real outcome");
	assert!(!recorded[0].1.lost);
	assert_eq!(claimable(&t), 0);
}

#[test]
fn test_a_recorded_err_outcome_is_completed_by_the_lease_timeout() {
	// Same crash window, failing outcome. The item must follow the err path (retry or dead), not be
	// double-charged with a second lost record for the same attempt.
	let t = engine_with_queue(ONE_PARTITION);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	claim_one(&t, "w1", 30);

	plant_attempt(
		&t,
		queue,
		1,
		1,
		QueueAttemptRecord {
			worker: "w1".to_string(),
			outcome: AttemptOutcome::Err,
			response: None,
			finished_at: t.mock_clock().now(),
			lost: false,
			anomaly: None,
		},
	);

	t.mock_clock().set_millis(31_000);
	lease_timeout(&t).run_slice();

	assert_eq!(state_of(&t, queue).status, QueueItemStatus::Ready, "attempt 1 of 2 still has budget");
	assert_eq!(attempts(&t, queue).len(), 1, "the existing outcome is authoritative; no loss is added");
}

#[test]
fn test_a_lease_timeout_that_crashed_after_recording_finishes_on_the_next_slice() {
	// Ordering is fixed: the lost record is written before the compare-and-set, so a crash in
	// between leaves a lost record on a still-leased item. The next slice must complete the
	// transition without writing a second record, or every crash would inflate the attempt history
	// and spend the budget twice as fast.
	let t = engine_with_queue(ONE_PARTITION);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	claim_one(&t, "doomed", 30);

	plant_attempt(
		&t,
		queue,
		1,
		1,
		QueueAttemptRecord {
			worker: String::new(),
			outcome: AttemptOutcome::Err,
			response: None,
			finished_at: t.mock_clock().now(),
			lost: true,
			anomaly: None,
		},
	);

	t.mock_clock().set_millis(31_000);
	lease_timeout(&t).run_slice();

	assert_eq!(state_of(&t, queue).status, QueueItemStatus::Ready);
	assert_eq!(attempts(&t, queue).len(), 1, "the planted loss must not be duplicated");
}

#[test]
fn test_a_second_slice_over_the_same_state_changes_nothing() {
	// run_slice is called on a timer forever. A sweep that transitioned an item it already
	// transitioned would decrement in_flight twice and corrupt the counters permanently.
	let t = engine_with_queue(ONE_PARTITION);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	claim_one(&t, "doomed", 30);

	t.mock_clock().set_millis(31_000);
	lease_timeout(&t).run_slice();
	let after_first = (state_of(&t, queue), counters(&t, queue), attempts(&t, queue).len());

	lease_timeout(&t).run_slice();

	assert_eq!(state_of(&t, queue), after_first.0);
	assert_eq!(counters(&t, queue), after_first.1);
	assert_eq!(attempts(&t, queue).len(), after_first.2);
}

#[test]
fn test_a_backlog_deeper_than_the_budget_drains_across_slices() {
	// The lease timeout shares one actor lane with every other lifecycle task, and its scan covers ready
	// items too. Without the cursor a budget smaller than the backlog would rescan the same head
	// every slice and never reach the tail, so a queue could hold expired leases indefinitely while
	// the task reported progress.
	let t = engine_with_queue(ONE_PARTITION);
	t.mock_clock().set_millis(0);
	for id in 1..=6 {
		t.command(&format!("INSERT test::jobs [{{ id: {id} }}]"));
	}
	let queue = queue_id(&t, "jobs");
	for worker in 1..=6 {
		claim_one(&t, &format!("doomed-{worker}"), 30);
	}
	t.set_config(ConfigKey::QueueLeaseTimeoutBatchSize, Value::Uint64(2));

	t.mock_clock().set_millis(31_000);
	let mut task = lease_timeout(&t);
	assert_eq!(task.run_slice(), Progress::Yielded, "a budget of 2 cannot cover 6 records in one slice");

	let mut slices = 1;
	while task.run_slice() == Progress::Yielded {
		slices += 1;
		assert!(slices < 20, "the cursor must advance; it is looping over the same head");
	}

	assert_eq!(
		states(&t, queue).iter().filter(|s| s.status == QueueItemStatus::Ready).count(),
		6,
		"every expired lease is timed out once the slices drain"
	);
	assert_eq!(attempts(&t, queue).len(), 6, "one loss per item, no duplicates across slices");
	assert_eq!(counters(&t, queue).in_flight, 0);
}

#[test]
fn test_the_lease_timeout_reaches_an_expired_lease_in_every_partition() {
	// Partitions have no fixed range, so a lease timeout that missed one would strand its leases forever.
	let t = engine_with_queue(
		"CREATE QUEUE test::jobs { id: int32, region: utf8 } WITH { partition: { by: { region } }, fifo: {}, retry: { attempts: 2 } }",
	);
	t.mock_clock().set_millis(0);
	t.command(r#"INSERT test::jobs [{ id: 1, region: "eu" }, { id: 2, region: "us" }, { id: 3, region: "ap" }]"#);
	let queue = queue_id(&t, "jobs");
	t.command(r#"CALL queue::claim("doomed", "test::jobs", 3, duration::seconds(30))"#);
	assert!(states(&t, queue).iter().all(|state| state.status == QueueItemStatus::Leased));

	t.mock_clock().set_millis(31_000);
	assert_eq!(lease_timeout(&t).run_slice(), Progress::Exhausted);

	let states = states(&t, queue);
	assert_eq!(states.len(), 3);
	assert!(states.iter().all(|state| state.status == QueueItemStatus::Ready), "every partition must be timed out");
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}

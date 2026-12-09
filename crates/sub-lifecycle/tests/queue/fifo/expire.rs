// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Expiry is the only destructive queue task, so most of what matters here is what it must NOT
//! delete: anything unfinished, anything inside its declared window, and anything it cannot date.
//!
//! Deduplication records follow their OWN declared ttl and are not coupled to item expiry: a
//! swept item keeps suppressing its key until that ttl elapses. Deleting the item is a storage
//! decision; the deduplication promise made to the caller is a separate one with its own clock.

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use arrow_array::RecordBatch;
use std::sync::Arc;

use reifydb_codec::frame::Frame;
use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	interface::{
		catalog::{
			config::{ConfigKey, GetConfig},
			id::buffer::QueueId,
			queue::{QueueItemState, QueueItemStatus, decode_queue_item_state},
		},
		store::SingleVersionRange,
	},
	key::queue::{QueueAttemptKey, QueueDeduplicationKey, QueueItemStateKey},
	lifecycle::{
		gate::{Gated, LifecycleStartupGate},
		metrics::LifecycleMetrics,
		progress::Progress,
		task::LifecycleTask,
	},
};
use reifydb_engine::engine::StandardEngine;
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_sub_lifecycle::{plane::LifecyclePlane, queue::expire::QueueExpireTask};
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::value::{Value, duration::Duration};

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn engine_with_queue(declaration: &str) -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin(declaration);
	t
}

fn sweeper(t: &TestEngine) -> QueueExpireTask {
	let engine: &StandardEngine = t.inner();
	QueueExpireTask::new(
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

fn attempt_count(t: &TestEngine, queue: QueueId) -> usize {
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let stream = txn.range(QueueAttemptKey::queue_scan(queue), RangeScope::All, 1024).unwrap();
	let mut count = 0;
	for item in stream {
		item.unwrap();
		count += 1;
	}
	count
}

fn deduplication_count(t: &TestEngine, queue: QueueId) -> usize {
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let stream = txn.range(QueueDeduplicationKey::full_scan(queue), RangeScope::All, 1024).unwrap();
	let mut count = 0;
	for item in stream {
		item.unwrap();
		count += 1;
	}
	count
}

fn items(t: &TestEngine) -> usize {
	t.query("FROM test::jobs").first().map(|frame: &Frame| frame.row_count()).unwrap_or(0)
}

fn token_of(frames: &[Frame]) -> String {
	let frame = frames.first().expect("claim must return a frame");
	assert_eq!(frame.row_count(), 1, "expected exactly one claimed item");
	match frame_column(&frame, "token").expect("the token column reads").unwrap().get_value(0) {
		Value::Utf8(t) => t,
		other => panic!("token must be Utf8, got {other:?}"),
	}
}

fn claim_one(t: &TestEngine) -> String {
	token_of(&t.command(r#"CALL queue::claim("w1", "test::jobs", 1, duration::seconds(30))"#))
}

fn finish(t: &TestEngine) {
	let token = claim_one(t);
	t.command(&format!(r#"CALL queue::ack("{token}")"#));
}

fn kill(t: &TestEngine) {
	let token = claim_one(t);
	t.command(&format!(r#"CALL queue::kill("{token}", none)"#));
}

#[test]
fn test_a_finished_item_is_deleted_once_it_outlives_the_declared_window() {
	// The whole point of retention.done: a completed item is history, and history is bounded. The
	// item row, its attempt records and its scheduling state must all go, or the queue leaks one of
	// the three forever.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h } }"#,
	);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	finish(&t);

	t.mock_clock().set_millis(3_600_001);
	assert_eq!(sweeper(&t).run_slice(), Progress::Exhausted);

	assert_eq!(items(&t), 0, "the item row must be gone");
	assert_eq!(attempt_count(&t, queue), 0, "the attempt history must go with the item");
	assert_eq!(states(&t, queue).len(), 0, "a state record without an item is a leak");
}

#[test]
fn test_a_dead_item_is_swept_too_which_bounds_replayability() {
	// Documented contract: the done ttl bounds how long a dead item can be replayed. Keeping dead
	// items forever would make retention.done a lie for exactly the items most likely to pile up.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h } }"#,
	);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	kill(&t);

	t.mock_clock().set_millis(3_600_001);
	sweeper(&t).run_slice();

	assert_eq!(items(&t), 0);
	assert_eq!(states(&t, queue).len(), 0);
}

#[test]
fn test_sweeping_a_dead_item_closes_its_replay_window_for_good() {
	// The other half of the contract above, from the operator's side: retention.done is also the
	// deadline for recovering a dead item. Once swept, replay must say so plainly instead of
	// reporting success against scheduling state that no longer exists - an operator who is told a
	// replay worked will stop looking for the lost work.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h } }"#,
	);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	kill(&t);
	t.command(r#"CALL queue::replay("test::jobs", 1)"#);
	assert_eq!(states(&t, queue)[0].status, QueueItemStatus::Ready, "before the sweep it is still recoverable");
	kill(&t);

	t.mock_clock().set_millis(3_600_001);
	sweeper(&t).run_slice();

	let err = t.command_err(r#"CALL queue::replay("test::jobs", 1)"#);
	assert!(err.contains("QUEUE_004"), "{err}");
	assert_eq!(states(&t, queue).len(), 0);
}

#[test]
fn test_a_finished_item_inside_the_window_survives() {
	// The cutoff is the contract. Sweeping one second early destroys audit data the operator was
	// promised, and there is no way to get it back.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h } }"#,
	);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	finish(&t);

	t.mock_clock().set_millis(3_599_999);
	sweeper(&t).run_slice();

	assert_eq!(items(&t), 1, "one millisecond inside the window is still inside it");
	assert_eq!(attempt_count(&t, queue), 1);
	assert_eq!(states(&t, queue).len(), 1);
}

#[test]
fn test_a_finished_item_exactly_one_window_old_is_swept_and_one_nanosecond_younger_survives() {
	// Off by one tick either way, the sweep destroys promised history or keeps expired history.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h } }"#,
	);
	t.mock_clock().set_nanos(0);
	t.command("INSERT test::jobs [{ id: 1 }, { id: 2 }]");
	let queue = queue_id(&t, "jobs");
	finish(&t);
	t.mock_clock().set_nanos(1);
	finish(&t);

	t.mock_clock().set_nanos(3_600_000_000_000);
	sweeper(&t).run_slice();

	assert_eq!(items(&t), 1, "only the item finished exactly one window ago may go");
	assert_eq!(attempt_count(&t, queue), 1, "the survivor keeps its attempt record");
	assert_eq!(states(&t, queue).len(), 1, "and its scheduling state");
}

#[test]
fn test_an_unfinished_item_is_never_swept_however_old_it_is() {
	// Age alone must never delete an unfinished promise. A ready item that outlived the window is
	// backlog, not garbage; deleting it silently drops work the caller was told was accepted.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h } }"#,
	);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	t.command("INSERT test::jobs [{ id: 2 }]");
	let queue = queue_id(&t, "jobs");
	claim_one(&t);

	t.mock_clock().set_millis(86_400_000);
	sweeper(&t).run_slice();

	assert_eq!(items(&t), 2, "a leased item and a ready item both outlive any done ttl");
	let statuses: Vec<QueueItemStatus> = states(&t, queue).iter().map(|s| s.status).collect();
	assert_eq!(statuses.len(), 2);
	assert!(statuses.contains(&QueueItemStatus::Leased));
	assert!(statuses.contains(&QueueItemStatus::Ready));
}

#[test]
fn test_a_queue_without_a_declared_window_keeps_everything() {
	// retention.done is opt-in. A queue that never declared one must accumulate, not silently adopt
	// a default that deletes the operator's data.
	let t = engine_with_queue("CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {} }");
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	finish(&t);

	t.mock_clock().set_millis(86_400_000_000);
	assert_eq!(sweeper(&t).run_slice(), Progress::Exhausted);

	assert_eq!(items(&t), 1);
	assert_eq!(states(&t, queue).len(), 1);
	assert_eq!(attempt_count(&t, queue), 1);
}

#[test]
fn test_a_terminal_item_with_no_attempt_record_is_left_alone() {
	// The terminal attempt's finished_at is the only clock expiry has. With no record and the
	// item row still present, the item cannot be dated - and an undateable item must be preserved
	// and reported, never deleted on the assumption that it is old enough.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h } }"#,
	);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	finish(&t);

	let mut txn = t.inner().begin_command(TestEngine::identity()).unwrap();
	txn.remove(vec![(QueueAttemptKey::new(queue, reifydb_value::value::row_number::RowNumber(1), 1).into(), None)])
		.unwrap();
	txn.commit().unwrap();

	t.mock_clock().set_millis(3_600_001);
	sweeper(&t).run_slice();

	assert_eq!(items(&t), 1, "an item that cannot be dated must survive");
	assert_eq!(states(&t, queue).len(), 1);
}

#[test]
fn test_an_orphan_state_record_from_a_crashed_sweep_is_collected() {
	// Deletion order is fixed: MVCC rows first, single-lane state second. A crash in between leaves
	// a state record pointing at nothing. Without this cleanup every crashed sweep would leak one
	// scheduling record per item, permanently.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h } }"#,
	);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	finish(&t);

	let mut txn = t.inner().begin_command(TestEngine::identity()).unwrap();
	txn.remove(vec![(
		reifydb_core::key::row::RowKey::new(queue, reifydb_value::value::row_number::RowNumber(1)).into(),
		None,
	)])
	.unwrap();
	txn.remove(vec![(QueueAttemptKey::new(queue, reifydb_value::value::row_number::RowNumber(1), 1).into(), None)])
		.unwrap();
	txn.commit().unwrap();
	assert_eq!(states(&t, queue).len(), 1, "the orphan is planted");

	t.mock_clock().set_millis(3_600_001);
	sweeper(&t).run_slice();

	assert_eq!(states(&t, queue).len(), 0, "the orphaned state record must be collected");
}

#[test]
fn test_a_swept_item_keeps_suppressing_its_deduplication_key() {
	// The deduplication window is the caller's contract and runs on its own ttl. Sweeping the item
	// is a storage decision that must not silently re-open a key the caller was told was taken - a
	// done ttl shorter than the dedup ttl would otherwise let the same work run twice.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h }, deduplicate: { by: {id}, ttl: 30d } }"#,
	);
	let queue = queue_id(&t, "jobs");
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	finish(&t);

	t.mock_clock().set_millis(3_600_001);
	sweeper(&t).run_slice();
	assert_eq!(items(&t), 0, "the item itself is past its done ttl");
	assert_eq!(deduplication_count(&t, queue), 1, "the deduplication record outlives the item it named");

	t.command("INSERT test::jobs [{ id: 1 }]");
	assert_eq!(items(&t), 0, "the key is still inside its 30d window, so the re-insert is deduplicated");
}

#[test]
fn test_a_deduplication_record_is_swept_once_its_own_ttl_elapses() {
	// Nothing else ever deletes these records: a key that is never reused is simply overwritten on
	// reuse, so without this sweep a queue with high-cardinality keys grows without bound.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h }, deduplicate: { by: {id}, ttl: 1d } }"#,
	);
	let queue = queue_id(&t, "jobs");
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	finish(&t);

	t.mock_clock().set_millis(86_400_001);
	sweeper(&t).run_slice();

	assert_eq!(deduplication_count(&t, queue), 0, "the record is past its own ttl");

	t.command("INSERT test::jobs [{ id: 1 }]");
	assert_eq!(items(&t), 1, "once the deduplication window closes the key is reusable");
}

#[test]
fn test_a_forever_deduplication_record_is_never_swept() {
	// `ttl: forever` is an explicit promise that the key can never be reused. A sweep that expired
	// it would let a caller's exactly-once key run a second time, which is the one thing the
	// declaration rules out.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h }, deduplicate: { by: {id}, ttl: forever } }"#,
	);
	let queue = queue_id(&t, "jobs");
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	finish(&t);

	t.mock_clock().set_millis(86_400_000_000);
	sweeper(&t).run_slice();

	assert_eq!(deduplication_count(&t, queue), 1);
	t.command("INSERT test::jobs [{ id: 1 }]");
	assert_eq!(items(&t), 0, "a forever key stays taken");
}

#[test]
fn test_expire_does_no_work_inside_the_startup_delay() {
	// Expiry is the destructive task, so it is gated: right after boot the floors it trusts are
	// not yet warm, and deleting on a cold floor is unrecoverable. The gate must suppress the sweep
	// entirely, not merely narrow it.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h } }"#,
	);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	finish(&t);

	t.mock_clock().set_millis(3_600_001);
	let gate = LifecycleStartupGate::arm(t.inner().clock().clone(), Duration::from_hours_const(1));
	let mut gated = Gated::new(sweeper(&t), gate);
	gated.run_slice();

	assert_eq!(items(&t), 1, "the gate must suppress a destructive sweep during the startup delay");
	assert_eq!(states(&t, queue).len(), 1);
}

#[test]
fn test_a_backlog_deeper_than_the_budget_drains_across_slices() {
	// The sweeper shares one lane with every other lifecycle task and scans unfinished items too.
	// Without a cursor a small budget would rescan the same head forever and the tail would never
	// be swept, while the task reported progress every slice.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h } }"#,
	);
	t.mock_clock().set_millis(0);
	for id in 1..=6 {
		t.command(&format!("INSERT test::jobs [{{ id: {id} }}]"));
		finish(&t);
	}
	let queue = queue_id(&t, "jobs");
	t.set_config(ConfigKey::QueueExpireBatchSize, Value::Uint64(2));

	t.mock_clock().set_millis(3_600_001);
	let mut task = sweeper(&t);
	assert_eq!(task.run_slice(), Progress::Yielded, "a budget of 2 cannot cover 6 records in one slice");

	let mut slices = 1;
	while task.run_slice() == Progress::Yielded {
		slices += 1;
		assert!(slices < 20, "the cursor must advance; it is looping over the same head");
	}

	assert_eq!(items(&t), 0, "every finished item is swept once the slices drain");
	assert_eq!(states(&t, queue).len(), 0);
	assert_eq!(attempt_count(&t, queue), 0);
}

#[test]
fn test_expire_sweeps_a_finished_item_in_every_partition() {
	// Partitions have no fixed range, so a sweep that missed one would keep its history forever.
	let t = engine_with_queue(
		r#"CREATE QUEUE test::jobs { id: int32, region: utf8 } WITH { partition: { by: { region } }, fifo: {}, retention: { done: 1h } }"#,
	);
	t.mock_clock().set_millis(0);
	t.command(r#"INSERT test::jobs [{ id: 1, region: "eu" }, { id: 2, region: "us" }, { id: 3, region: "ap" }]"#);
	let queue = queue_id(&t, "jobs");
	finish(&t);
	finish(&t);
	finish(&t);

	t.mock_clock().set_millis(3_600_001);
	assert_eq!(sweeper(&t).run_slice(), Progress::Exhausted);

	assert_eq!(items(&t), 0, "every partition's item row must be gone");
	assert_eq!(states(&t, queue).len(), 0, "a state record without an item is a leak");
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}

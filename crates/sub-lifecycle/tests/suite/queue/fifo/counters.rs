// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	panic::{AssertUnwindSafe, catch_unwind},
	sync::Arc,
};

use reifydb_codec::{
	result_set::ResultSet,
	row::{
		pod::EncodedPodRow,
		shape::{RowFamily, RowShape, RowShapeField},
	},
};
use reifydb_core::interface::store::{SingleVersionGet, SingleVersionRange};
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	interface::catalog::{
		config::GetConfig,
		id::buffer::QueueId,
		queue::{
			Queue, QueuePartitionCounters, decode_queue_partition_counters, encode_queue_partition_counters,
		},
	},
	key::queue::{QueueItemStateKey, QueuePartitionKey},
	lifecycle::{metrics::LifecycleMetrics, progress::Progress, task::LifecycleTask},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_sub_lifecycle::{
	plane::LifecyclePlane,
	queue::{expire::QueueExpireTask, lease_timeout::QueueLeaseTimeoutTask},
};
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_transaction_api::{queue::scheduling::remove_item_states, transaction::Transaction};
use reifydb_value::value::{Value, row_number::RowNumber, value_type::ValueType};

const RETAINED: &str = r#"CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h } }"#;
const TWO_ATTEMPTS: &str = "CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retry: { attempts: 2 } }";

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

fn lease_timeout(t: &TestEngine) -> QueueLeaseTimeoutTask {
	let engine: &StandardEngine = t.inner();
	QueueLeaseTimeoutTask::new(
		engine.clone(),
		LifecyclePlane::for_engine(engine, LifecycleMetrics::new()),
		engine.clock().clone(),
		Arc::new(engine.catalog()) as Arc<dyn GetConfig>,
	)
}

fn queue_id(t: &TestEngine) -> QueueId {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
	catalog.find_queue_by_name(&mut txn, namespace.id(), "jobs").unwrap().unwrap().id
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

fn plant_counters(t: &TestEngine, queue: QueueId, planted: QueuePartitionCounters) {
	let lock_key = QueuePartitionKey::new(queue, Queue::UNPARTITIONED);
	let mut tx = t.inner().single().begin_command_ranged(&system_ctx(), [&lock_key.encode()], vec![]).unwrap();
	tx.set(vec![(lock_key.clone(), encode_queue_partition_counters(&planted))]).unwrap();
	tx.commit().unwrap();
}

fn state_rows(t: &TestEngine, queue: QueueId) -> Vec<u64> {
	let store = t.inner().single().read_store();
	SingleVersionRange::range_batch(&store, &system_ctx(), QueueItemStateKey::queue_scan(queue).encode(), 1024)
		.unwrap()
		.items
		.iter()
		.map(|item| QueueItemStateKey::decode(&item.key).unwrap().row.0)
		.collect()
}

fn plant_undecodable_state(t: &TestEngine, queue: QueueId, row: u64) {
	// The shape must match the stored item state shape field for field, otherwise status lands elsewhere.
	let shape = RowShape::new(
		RowFamily::Pod,
		vec![
			RowShapeField::of("status", ValueType::Uint8),
			RowShapeField::of("attempt", ValueType::Uint32),
			RowShapeField::of("budget_base", ValueType::Uint32),
			RowShapeField::of("key_hash", ValueType::Uint64),
			RowShapeField::of("not_before", ValueType::DateTime),
			RowShapeField::of("lease_deadline", ValueType::DateTime),
			RowShapeField::of("backoff_until", ValueType::DateTime),
		],
	);
	let mut state = shape.allocate_pod();
	shape.set::<u8>(&mut state, 0, 99);
	shape.set::<u32>(&mut state, 1, 1);
	shape.set::<u32>(&mut state, 2, 0);
	shape.set::<u64>(&mut state, 3, 0);

	let lock_key = QueuePartitionKey::new(queue, Queue::UNPARTITIONED);
	let state_key = QueueItemStateKey::new(queue, Queue::UNPARTITIONED, RowNumber(row));
	let mut tx = t
		.inner()
		.single()
		.begin_command_ranged(
			&system_ctx(),
			[&lock_key.encode()],
			vec![QueueItemStateKey::partition_scan(queue, &Queue::UNPARTITIONED).encode()],
		)
		.unwrap();
	tx.set(vec![(state_key.clone(), state.freeze())]).unwrap();
	tx.commit().unwrap();
}

fn claim_one(t: &TestEngine) -> String {
	let result_sets = t.command(r#"CALL queue::claim("w1", "test::jobs", 1, duration::seconds(30))"#);
	let result_set: &ResultSet = result_sets.first().expect("claim must return a result set");
	assert_eq!(result_set.row_count(), 1, "expected exactly one claimed item");
	let (_, _, tokens) = typed_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _, _)| column == "token")
		.expect("claim must return a token column");
	match &tokens[0] {
		Value::Utf8(token) => token.clone(),
		other => panic!("token must be Utf8, got {other:?}"),
	}
}

fn finish(t: &TestEngine) {
	let token = claim_one(t);
	t.command(&format!(r#"CALL queue::ack("{token}")"#));
}

fn kill(t: &TestEngine) {
	let token = claim_one(t);
	t.command(&format!(r#"CALL queue::kill("{token}", none)"#));
}

fn panic_message(run: impl FnOnce() -> Progress) -> String {
	let payload = catch_unwind(AssertUnwindSafe(run)).expect_err("the task must panic");
	match payload.downcast::<String>() {
		Ok(message) => *message,
		Err(_) => panic!("the task panicked without a formatted message"),
	}
}

#[test]
fn test_expire_lowers_done_and_dead_when_it_removes_their_states() {
	// done and dead count states that exist now, so the sweep must lower them with every state it removes.
	let t = engine_with_queue(RETAINED);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }, { id: 2 }, { id: 3 }]");
	let queue = queue_id(&t);
	finish(&t);
	finish(&t);
	kill(&t);
	assert_eq!((counters(&t, queue).done, counters(&t, queue).dead), (2, 1));

	t.mock_clock().set_millis(3_600_001);
	assert_eq!(sweeper(&t).run_slice(), Progress::Exhausted);

	assert!(state_rows(&t, queue).is_empty(), "every terminal state must be swept");
	assert_eq!(counters(&t, queue), QueuePartitionCounters::default());
}

#[test]
fn test_a_lease_timeout_counts_the_item_as_dead_only_once_the_retry_budget_is_spent() {
	// A lost lease that still has budget must leave dead at zero, and the last one must raise it.
	let t = engine_with_queue(TWO_ATTEMPTS);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t);

	claim_one(&t);
	t.mock_clock().set_millis(31_000);
	lease_timeout(&t).run_slice();
	assert_eq!(counters(&t, queue).dead, 0, "attempt 1 of 2 is recoverable");
	assert_eq!(counters(&t, queue).depth, 1);

	t.mock_clock().set_millis(41_000);
	claim_one(&t);
	t.mock_clock().set_millis(72_000);
	lease_timeout(&t).run_slice();

	assert_eq!(
		counters(&t, queue),
		QueuePartitionCounters {
			depth: 0,
			in_flight: 0,
			blocked_keys: 0,
			dead: 1,
			done: 0,
		}
	);
}

#[test]
fn test_the_sweep_raises_on_an_item_state_it_cannot_decode_and_leaves_the_row() {
	// An undecodable state has no known status, so the sweep must stop and never skip or remove it.
	let t = engine_with_queue(RETAINED);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t);
	finish(&t);
	plant_undecodable_state(&t, queue, 7);
	let before = counters(&t, queue);

	t.mock_clock().set_millis(3_600_001);
	let mut task = sweeper(&t);
	let message = panic_message(|| task.run_slice());

	assert!(message.contains("queue expire failed to scan the item states"), "{message}");
	assert!(
		message.contains(&format!(
			"queue {} partition Partition() item 7 holds an item state that does not decode",
			queue.0
		)),
		"{message}"
	);
	assert_eq!(state_rows(&t, queue), vec![7, 1], "the sweep must leave every state row in place");
	assert_eq!(counters(&t, queue), before);
}

#[test]
fn test_removing_an_item_state_that_does_not_decode_raises_and_leaves_the_row() {
	// Removing a state of unknown status would lower no counter, so it must raise instead.
	let t = engine_with_queue(RETAINED);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t);
	finish(&t);
	plant_undecodable_state(&t, queue, 7);
	let before = counters(&t, queue);

	let err = remove_item_states(
		&system_ctx(),
		t.inner().single(),
		queue,
		Queue::UNPARTITIONED,
		&[RowNumber(1), RowNumber(7)],
	)
	.unwrap_err();

	assert!(
		err.0.message.contains(&format!(
			"queue {} partition Partition() item 7 holds an item state that does not decode",
			queue.0
		)),
		"{}",
		err.0.message
	);
	assert_eq!(state_rows(&t, queue), vec![7, 1], "a refused removal must leave every state row in place");
	assert_eq!(counters(&t, queue), before);
}

#[test]
fn test_the_expire_task_panics_when_removing_item_states_fails() {
	// A counter underflow in the sweep must stop the task, otherwise it fires every tick and fixes nothing.
	let t = engine_with_queue(RETAINED);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t);
	finish(&t);
	plant_counters(
		&t,
		queue,
		QueuePartitionCounters {
			done: 0,
			..counters(&t, queue)
		},
	);

	t.mock_clock().set_millis(3_600_001);
	let mut task = sweeper(&t);
	let message = panic_message(|| task.run_slice());

	assert!(
		message.contains(&format!(
			"queue expire failed to remove the item states of queue {} partition Partition()",
			queue.0
		)),
		"{message}"
	);
	assert!(message.contains("QUEUE_006") || message.contains("queue counter underflow"), "{message}");
	assert_eq!(state_rows(&t, queue), vec![1], "the state must survive a refused removal");
}

#[test]
fn test_the_lease_timeout_task_panics_when_a_transition_fails() {
	// A counter underflow in the lease timeout must stop the task, never be logged as zero timeouts.
	let t = engine_with_queue(TWO_ATTEMPTS);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t);
	claim_one(&t);
	plant_counters(
		&t,
		queue,
		QueuePartitionCounters {
			in_flight: 0,
			..counters(&t, queue)
		},
	);

	t.mock_clock().set_millis(31_000);
	let mut task = lease_timeout(&t);
	let message = panic_message(|| task.run_slice());

	assert!(
		message.contains(&format!(
			"queue lease timeout failed to transition the expired leases of queue {} partition Partition()",
			queue.0
		)),
		"{message}"
	);
	assert!(message.contains("counter in_flight holds 0 and cannot be lowered by 1"), "{message}");
}

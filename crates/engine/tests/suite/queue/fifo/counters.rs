// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{result_set::ResultSet, row::pod::EncodedPodRow};
use reifydb_core::interface::store::{SingleVersionGet, SingleVersionRange};
use reifydb_model::{
	interface::catalog::{
		id::buffer::QueueId,
		queue::{
			Queue, QueueItemState, QueuePartitionCounters, decode_queue_item_state,
			decode_queue_partition_counters, encode_queue_partition_counters,
		},
	},
	key::queue::{QueueItemStateKey, QueuePartitionKey},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_transaction_api::{
	change::{QueueAckTransition, QueueRowAck},
	queue::scheduling::{apply_ack_transitions, apply_replay_transition, remove_item_states},
	transaction::Transaction,
};
use reifydb_value::value::{Value, row_number::RowNumber};

const PLAIN: &str = "CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {} }";
const TWO_ATTEMPTS: &str = "CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {}, retry: { attempts: 2 } }";
const KEYED: &str = "CREATE QUEUE test::jobs { id: int32, tenant: utf8 } WITH { fifo: { ordered_by: tenant } }";

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn engine_with_queue(declaration: &str) -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin(declaration);
	t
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

fn state_of(t: &TestEngine, queue: QueueId, row: u64) -> QueueItemState {
	let store = t.inner().single().read_store();
	SingleVersionRange::range_batch(&store, &system_ctx(), QueueItemStateKey::queue_scan(queue).encode(), 1024)
		.unwrap()
		.items
		.iter()
		.find(|item| QueueItemStateKey::decode(&item.key).unwrap().row.0 == row)
		.map(|item| decode_queue_item_state(EncodedPodRow::view(&item.bytes)).unwrap())
		.unwrap_or_else(|| panic!("item {row} must have a state record"))
}

fn claim(t: &TestEngine, count_max: u32) -> Vec<(u64, String)> {
	let result_sets =
		t.command(&format!(r#"CALL queue::claim("w1", "test::jobs", {count_max}, duration::seconds(30))"#));
	column(&result_sets, "item")
		.into_iter()
		.zip(column(&result_sets, "token"))
		.map(|pair| match pair {
			(Value::Uint64(item), Value::Utf8(token)) => (item, token),
			other => panic!("claim returned an unexpected item and token pair: {other:?}"),
		})
		.collect()
}

fn token_of(claimed: &[(u64, String)], row: u64) -> &str {
	&claimed.iter().find(|(item, _)| *item == row).unwrap_or_else(|| panic!("item {row} must be claimed")).1
}

fn ack_transition(t: &TestEngine, queue: QueueId, row: u64, key_hash: Option<u64>) -> QueueRowAck {
	QueueRowAck {
		queue_id: queue,
		partition: Queue::UNPARTITIONED,
		key_hash,
		row_number: RowNumber(row),
		attempt: state_of(t, queue, row).attempt,
		transition: QueueAckTransition::Done,
	}
}

fn column(result_sets: &[ResultSet], name: &str) -> Vec<Value> {
	let result_set = result_sets.first().expect("a query must always return a result set");
	typed_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _, _)| column == name)
		.map(|(_, _, values)| values)
		.unwrap_or_else(|| panic!("result has no column {name}"))
}

fn uint64_column(result_sets: &[ResultSet], name: &str) -> u64 {
	let values = column(result_sets, name);
	assert_eq!(values.len(), 1, "expected exactly one row");
	match values[0] {
		Value::Uint64(value) => value,
		ref other => panic!("column {name} must be Uint64, got {other:?}"),
	}
}

#[test]
fn test_an_ack_counts_the_item_as_done() {
	// done must rise by exactly the acked items, otherwise the expire sweep underflows it later.
	let t = engine_with_queue(PLAIN);
	t.command("INSERT test::jobs [{ id: 1 }, { id: 2 }]");
	let queue = queue_id(&t);
	let claimed = claim(&t, 2);

	t.command(&format!(r#"CALL queue::ack("{}")"#, token_of(&claimed, 1)));

	assert_eq!(
		counters(&t, queue),
		QueuePartitionCounters {
			depth: 0,
			in_flight: 1,
			blocked_keys: 0,
			dead: 0,
			done: 1,
		}
	);
}

#[test]
fn test_a_kill_counts_the_item_as_dead() {
	// dead must rise on a kill and done must not, otherwise a replay underflows dead.
	let t = engine_with_queue(PLAIN);
	t.command("INSERT test::jobs [{ id: 1 }, { id: 2 }]");
	let queue = queue_id(&t);
	let claimed = claim(&t, 2);

	t.command(&format!(r#"CALL queue::kill("{}", none)"#, token_of(&claimed, 2)));

	assert_eq!(
		counters(&t, queue),
		QueuePartitionCounters {
			depth: 0,
			in_flight: 1,
			blocked_keys: 0,
			dead: 1,
			done: 0,
		}
	);
}

#[test]
fn test_a_fail_counts_the_item_as_dead_only_once_the_retry_budget_is_spent() {
	// A retried fail must leave dead at zero, otherwise dead counts items that are still deliverable.
	let t = engine_with_queue(TWO_ATTEMPTS);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t);

	let first = claim(&t, 1);
	t.command(&format!(r#"CALL queue::fail("{}", none)"#, token_of(&first, 1)));
	assert_eq!(counters(&t, queue).dead, 0, "a fail inside the budget must not count as dead");
	assert_eq!(counters(&t, queue).depth, 1);

	t.mock_clock().advance_millis(10_000);
	let second = claim(&t, 1);
	t.command(&format!(r#"CALL queue::fail("{}", none)"#, token_of(&second, 1)));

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
fn test_a_replay_moves_the_item_from_dead_back_to_depth() {
	// dead counts states that are dead now, so a replay must lower it, never leave a lifetime total.
	let t = engine_with_queue(PLAIN);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t);
	let claimed = claim(&t, 1);
	t.command(&format!(r#"CALL queue::kill("{}", none)"#, token_of(&claimed, 1)));
	assert_eq!(counters(&t, queue).dead, 1);

	t.command(r#"CALL queue::replay("test::jobs", 1)"#);

	assert_eq!(
		counters(&t, queue),
		QueuePartitionCounters {
			depth: 1,
			in_flight: 0,
			blocked_keys: 0,
			dead: 0,
			done: 0,
		}
	);
}

#[test]
fn test_the_system_tables_show_dead_and_done() {
	// Both tables must read dead and done from their own counter, otherwise operators see them swapped.
	let t = engine_with_queue(PLAIN);
	t.command("INSERT test::jobs [{ id: 1 }, { id: 2 }, { id: 3 }]");
	let queue = queue_id(&t);
	let claimed = claim(&t, 3);
	t.command(&format!(r#"CALL queue::ack("{}")"#, token_of(&claimed, 1)));
	t.command(&format!(r#"CALL queue::ack("{}")"#, token_of(&claimed, 2)));
	t.command(&format!(r#"CALL queue::kill("{}", none)"#, token_of(&claimed, 3)));

	let queues = t.query(r#"FROM system::queues filter { name == "jobs" }"#);
	assert_eq!(uint64_column(&queues, "dead"), 1);
	assert_eq!(uint64_column(&queues, "done"), 2);

	let partitions = t.query(&format!("FROM system::queue::partitions filter {{ queue_id == {} }}", queue.0));
	assert_eq!(uint64_column(&partitions, "dead"), 1);
	assert_eq!(uint64_column(&partitions, "done"), 2);
}

#[test]
fn test_a_claim_raises_on_a_depth_counter_that_is_too_low() {
	// A depth lower than the items leased must stop the claim, never saturate at zero.
	let t = engine_with_queue(PLAIN);
	t.command("INSERT test::jobs [{ id: 1 }, { id: 2 }]");
	let queue = queue_id(&t);
	plant_counters(
		&t,
		queue,
		QueuePartitionCounters {
			depth: 1,
			..counters(&t, queue)
		},
	);

	let err = t.command_err(r#"CALL queue::claim("w1", "test::jobs", 2, duration::seconds(30))"#);

	assert!(err.contains("QUEUE_006"), "{err}");
	assert!(err.contains("counter depth holds 1 and cannot be lowered by 2"), "{err}");
	assert!(err.contains(&format!("queue {} partition Partition()", queue.0)), "{err}");
}

#[test]
fn test_an_ack_raises_on_an_in_flight_counter_that_is_too_low() {
	// An in_flight lower than the acks applied must stop the transition, never saturate at zero.
	let t = engine_with_queue(PLAIN);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t);
	claim(&t, 1);
	plant_counters(
		&t,
		queue,
		QueuePartitionCounters {
			in_flight: 0,
			..counters(&t, queue)
		},
	);

	let err = apply_ack_transitions(
		&system_ctx(),
		t.inner().single(),
		queue,
		Queue::UNPARTITIONED,
		&[ack_transition(&t, queue, 1, None)],
	)
	.unwrap_err();

	assert_eq!(err.0.code, "QUEUE_006", "{}", err.0.message);
	assert!(err.0.message.contains("counter in_flight holds 0 and cannot be lowered by 1"), "{}", err.0.message);
	assert_eq!(counters(&t, queue).done, 0, "a refused transition must not count the item as done");
}

#[test]
fn test_an_ack_raises_on_a_blocked_keys_counter_that_is_too_low() {
	// Promoting the last parked sibling must stop on blocked_keys 0, never saturate at zero.
	let t = engine_with_queue(KEYED);
	t.command(r#"INSERT test::jobs [{ id: 1, tenant: "a" }, { id: 2, tenant: "a" }]"#);
	let queue = queue_id(&t);
	assert_eq!(counters(&t, queue).blocked_keys, 1, "the second item of the key must be parked");
	claim(&t, 1);
	plant_counters(
		&t,
		queue,
		QueuePartitionCounters {
			blocked_keys: 0,
			..counters(&t, queue)
		},
	);
	let key_hash = state_of(&t, queue, 1).key_hash;

	let err = apply_ack_transitions(
		&system_ctx(),
		t.inner().single(),
		queue,
		Queue::UNPARTITIONED,
		&[ack_transition(&t, queue, 1, Some(key_hash))],
	)
	.unwrap_err();

	assert_eq!(err.0.code, "QUEUE_006", "{}", err.0.message);
	assert!(err.0.message.contains("counter blocked_keys holds 0 and cannot be lowered by 1"), "{}", err.0.message);
}

#[test]
fn test_a_replay_raises_on_a_dead_counter_that_is_too_low() {
	// A replay with dead at 0 must stop, never saturate at zero.
	let t = engine_with_queue(PLAIN);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t);
	let claimed = claim(&t, 1);
	t.command(&format!(r#"CALL queue::kill("{}", none)"#, token_of(&claimed, 1)));
	plant_counters(
		&t,
		queue,
		QueuePartitionCounters {
			dead: 0,
			..counters(&t, queue)
		},
	);

	let err = apply_replay_transition(
		&system_ctx(),
		t.inner().single(),
		queue,
		Queue::UNPARTITIONED,
		RowNumber(1),
		None,
	)
	.err()
	.expect("a replay over a dead counter of 0 must raise");

	assert_eq!(err.0.code, "QUEUE_006", "{}", err.0.message);
	assert!(err.0.message.contains("counter dead holds 0 and cannot be lowered by 1"), "{}", err.0.message);
	assert_eq!(counters(&t, queue).depth, 0, "a refused replay must not add depth");
}

#[test]
fn test_removing_a_done_state_raises_on_a_done_counter_that_is_too_low() {
	// Removing a done state with done at 0 must stop and keep the state, never saturate at zero.
	let t = engine_with_queue(PLAIN);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t);
	let claimed = claim(&t, 1);
	t.command(&format!(r#"CALL queue::ack("{}")"#, token_of(&claimed, 1)));
	plant_counters(
		&t,
		queue,
		QueuePartitionCounters {
			done: 0,
			..counters(&t, queue)
		},
	);

	let err = remove_item_states(&system_ctx(), t.inner().single(), queue, Queue::UNPARTITIONED, &[RowNumber(1)])
		.unwrap_err();

	assert_eq!(err.0.code, "QUEUE_006", "{}", err.0.message);
	assert!(err.0.message.contains("counter done holds 0 and cannot be lowered by 1"), "{}", err.0.message);
	state_of(&t, queue, 1);
}

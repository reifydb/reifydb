// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{result_set::ResultSet, row::pod::EncodedPodRow};
use reifydb_core::interface::store::SingleVersionRange;
use reifydb_model::{
	interface::catalog::{
		id::buffer::QueueId,
		queue::{QueueItemState, decode_queue_item_state},
	},
	key::queue::QueueItemStateKey,
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::{Value, datetime::DateTime};

const ONE_PARTITION: &str = "CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {} }";

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn engine_with_queue(declaration: &str) -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin(declaration);
	t
}

fn queue_id(t: &TestEngine, name: &str) -> QueueId {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
	catalog.find_queue_by_name(&mut txn, namespace.id(), name).unwrap().unwrap().id
}

fn state_of(t: &TestEngine, queue: QueueId) -> QueueItemState {
	let store = t.inner().single().read_store();
	SingleVersionRange::range_batch(&store, &system_ctx(), QueueItemStateKey::queue_scan(queue).encode(), 1024)
		.unwrap()
		.items
		.iter()
		.map(|item| decode_queue_item_state(EncodedPodRow::view(&item.bytes)).unwrap())
		.next()
		.expect("the queue must hold exactly one item")
}

fn claim_one(t: &TestEngine, worker: &str) -> String {
	let result_sets =
		t.command(&format!(r#"CALL queue::claim("{worker}", "test::jobs", 1, duration::seconds(30))"#));
	match typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == "token")
		.unwrap()
		.2[0]
	.clone()
	{
		Value::Utf8(t) => t,
		other => panic!("token must be Utf8, got {other:?}"),
	}
}

fn deadline_of(result_sets: &[ResultSet]) -> DateTime {
	match typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == "deadline")
		.unwrap()
		.2[0]
	.clone()
	{
		Value::DateTime(d) => d,
		other => panic!("deadline must be DateTime, got {other:?}"),
	}
}

#[test]
fn test_extend_moves_the_deadline_of_a_live_lease() {
	// A worker holding a long-running task keeps its lease alive with this call. If the new
	// deadline never reached the state record the lease timeout task would take the item back mid-execution
	// and hand the same work to someone else.
	let t = engine_with_queue(ONE_PARTITION);
	t.mock_clock().set_nanos(1_000);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	let token = claim_one(&t, "w1");
	assert_eq!(state_of(&t, queue).lease_deadline, Some(DateTime::from_nanos(1_000 + 30 * 1_000_000_000)));

	t.mock_clock().set_nanos(20 * 1_000_000_000);
	let result_sets = t.command(&format!(r#"CALL queue::extend("{token}", duration::seconds(60))"#));

	let expected = DateTime::from_nanos(80 * 1_000_000_000);
	assert_eq!(deadline_of(&result_sets), expected);
	assert_eq!(state_of(&t, queue).lease_deadline, Some(expected), "the durable record must carry the extension");
}

#[test]
fn test_extend_never_shortens_a_deadline() {
	// Extend is monotonic on purpose. A worker that asks for a shorter window than it already
	// holds - a retry with a smaller ttl, or a clock that moved - must not accidentally hand its
	// own lease back early while it is still working.
	let t = engine_with_queue(ONE_PARTITION);
	t.mock_clock().set_nanos(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	let token = claim_one(&t, "w1");
	let original = state_of(&t, queue).lease_deadline.unwrap();

	let result_sets = t.command(&format!(r#"CALL queue::extend("{token}", duration::seconds(5))"#));

	assert_eq!(deadline_of(&result_sets), original, "a shorter request must return the existing deadline");
	assert_eq!(state_of(&t, queue).lease_deadline, Some(original));
}

#[test]
fn test_extend_fails_hard_once_the_item_has_been_acked() {
	// The whole point of the contract: a worker whose lease is gone must be told, not quietly
	// allowed to carry on. Returning success here would leave it writing results for work that
	// has already been redelivered to somebody else.
	let t = engine_with_queue(ONE_PARTITION);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let token = claim_one(&t, "w1");
	t.command(&format!(r#"CALL queue::ack("{token}")"#));

	let err = t.command_err(&format!(r#"CALL queue::extend("{token}", duration::seconds(60))"#));

	assert!(err.contains("QUEUE_002"), "{err}");
	assert!(err.contains("not leased"), "{err}");
}

#[test]
fn test_extend_fails_hard_for_an_attempt_that_is_no_longer_current() {
	// After a lease expires and the item is reissued, the old holder's token still parses. Only
	// the attempt number distinguishes it, so extending on a mismatch would let a zombie worker
	// hold a lease that belongs to its successor.
	let t = engine_with_queue(ONE_PARTITION);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let token = claim_one(&t, "w1");
	let superseded = token.replace(":1:w1", ":2:w1");

	let err = t.command_err(&format!(r#"CALL queue::extend("{superseded}", duration::seconds(60))"#));

	assert!(err.contains("QUEUE_002"), "{err}");
	assert!(err.contains("later attempt"), "{err}");
}

#[test]
fn test_extend_fails_hard_for_an_item_with_no_scheduling_state() {
	// A well-formed token can name an item that never existed or whose queue was dropped. That
	// must be a hard error rather than a silent success, for the same abandon-the-task reason.
	let t = engine_with_queue(ONE_PARTITION);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");

	let err = t.command_err(&format!(r#"CALL queue::extend("qt1:{}::9999:1:w1", duration::seconds(60))"#, queue.0));

	assert!(err.contains("QUEUE_002"), "{err}");
}

#[test]
fn test_extend_rejects_a_malformed_token() {
	// Same network-facing parser as ack; a forged token must never be resolved to an item.
	let t = engine_with_queue(ONE_PARTITION);

	let err = t.command_err(r#"CALL queue::extend("nonsense", duration::seconds(60))"#);

	assert!(err.contains("QUEUE_003"), "{err}");
}

#[test]
fn test_extend_is_rejected_outside_a_command_transaction() {
	// Extend writes to the single lane; a query-lane call would report a new deadline that was
	// never persisted, which is worse than failing.
	let t = engine_with_queue(ONE_PARTITION);

	let err = t.query_err(r#"CALL queue::extend("qt1:1::1:1:w1", duration::seconds(60))"#);

	assert!(err.contains("must run in a command transaction"), "{err}");
}

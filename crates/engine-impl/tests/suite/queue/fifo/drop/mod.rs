// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Arc, thread};

use reifydb_core::interface::store::SingleVersionRange;
use reifydb_engine_impl::session::Session;
use reifydb_model::{
	execution::ExecutionResult,
	interface::catalog::{id::buffer::QueueId, queue::Queue},
	key::queue::{QueueItemStateKey, QueueKeyActiveKey},
};
use reifydb_runtime::context::{RuntimeContext, clock::Clock, transaction::TransactionContext};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::{duration::Duration, identity::IdentityId, queue::claim_count::ClaimCount};

mod os_threads;

const PLAIN: &str = "CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {} }";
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

fn find_queue(t: &TestEngine) -> Queue {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
	catalog.find_queue_by_name(&mut txn, namespace.id(), "jobs").unwrap().unwrap()
}

fn state_count(t: &TestEngine, queue: QueueId) -> usize {
	let store = t.inner().single().read_store();
	SingleVersionRange::range_batch(&store, &system_ctx(), QueueItemStateKey::queue_scan(queue).encode(), 1024)
		.unwrap()
		.items
		.len()
}

fn chain_count(t: &TestEngine, queue: QueueId) -> usize {
	let store = t.inner().single().read_store();
	SingleVersionRange::range_batch(&store, &system_ctx(), QueueKeyActiveKey::queue_scan(queue).encode(), 1024)
		.unwrap()
		.items
		.len()
}

fn claimable(t: &TestEngine) -> usize {
	TestEngine::row_count(&t.command(r#"CALL queue::claim("probe", "test::jobs", 10, duration::seconds(30))"#))
}

fn claim_wait(session: &Session, wait_for: Duration) -> ExecutionResult {
	session.claim_wait("test::jobs", "w1", ClaimCount::new(10), Duration::from_seconds(30).unwrap(), wait_for)
}

fn await_parked(t: &TestEngine, queue: QueueId) {
	let registry = t.inner().queue_wake();
	let deadline = Clock::Real.instant() + Duration::from_seconds(5).unwrap();

	while registry.parked(queue) < 1 {
		assert!(Clock::Real.instant() < deadline, "the worker never parked");
		thread::yield_now();
	}
}

#[test]
fn test_drop_queue_wipes_the_ordered_by_entries_of_items_still_active() {
	// Queue ids are reused, so ordered_by entries must never outlive the queue that wrote them.
	let t = engine_with_queue(KEYED);
	t.command(r#"INSERT test::jobs [{ id: 1, tenant: "a" }, { id: 2, tenant: "a" }, { id: 3, tenant: "b" }]"#);
	let queue = find_queue(&t).id;
	assert_eq!(chain_count(&t, queue), 3, "every active item of an ordered queue must hold an entry");

	t.admin("DROP QUEUE test::jobs");

	assert_eq!(chain_count(&t, queue), 0, "ordered_by entries must not outlive the queue");
	assert_eq!(state_count(&t, queue), 0);
}

#[test]
fn test_a_rolled_back_drop_leaves_the_items_claimable() {
	// The wipe must run only after commit, otherwise a rolled-back drop leaves a queue with no work.
	let t = engine_with_queue(PLAIN);
	t.command("INSERT test::jobs [{ id: 1 }, { id: 2 }]");
	let queue = find_queue(&t);
	let queue_id = queue.id;

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	t.inner().catalog().drop_queue(&mut txn, queue).unwrap();
	txn.rollback().unwrap();

	assert_eq!(state_count(&t, queue_id), 2, "a rolled-back drop must keep the scheduling state");
	assert_eq!(claimable(&t), 2, "a rolled-back drop must leave every item claimable");
}

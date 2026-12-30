// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	result_set::ResultSet,
	row::{pod::EncodedPodRow, queue_attempt::EncodedQueueAttemptRow},
};
use reifydb_core::interface::store::{SingleVersionGet, SingleVersionRange};
use reifydb_model::{
	interface::catalog::{
		id::buffer::QueueId,
		queue::{
			Queue, QueueAttemptRecord, QueueItemState, QueueItemStatus, QueuePartitionCounters,
			decode_queue_attempt, decode_queue_item_state, decode_queue_partition_counters,
		},
	},
	key::{
		any::TaggedKey,
		queue::{QueueAttemptKey, QueueDueKey, QueueItemStateKey, QueuePartitionKey},
	},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_testing::{
	engine::TestEngine,
	flow::rows::{row_values, typed_columns},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::{Value, partition::Partition, row_number::RowNumber, system_columns::SystemColumn};

const ONE_PARTITION: &str = "CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {} }";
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

fn queue_id(t: &TestEngine, name: &str) -> QueueId {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
	catalog.find_queue_by_name(&mut txn, namespace.id(), name).unwrap().unwrap().id
}

fn states(t: &TestEngine, queue: QueueId) -> Vec<(QueueItemStateKey, QueueItemState)> {
	let store = t.inner().single().read_store();
	SingleVersionRange::range_batch(&store, &system_ctx(), QueueItemStateKey::queue_scan(queue).encode(), 1024)
		.unwrap()
		.items
		.iter()
		.map(|item| {
			(
				QueueItemStateKey::decode(&item.key).unwrap(),
				decode_queue_item_state(EncodedPodRow::view(&item.bytes)).unwrap(),
			)
		})
		.collect()
}

fn state_of(t: &TestEngine, queue: QueueId) -> QueueItemState {
	states(t, queue).into_iter().next().expect("the queue must hold exactly one item").1
}

fn dues(t: &TestEngine, queue: QueueId) -> Vec<QueueDueKey> {
	let store = t.inner().single().read_store();
	SingleVersionRange::range_batch(&store, &system_ctx(), QueueDueKey::queue_scan(queue).encode(), 1024)
		.unwrap()
		.items
		.iter()
		.map(|item| QueueDueKey::decode(&item.key).unwrap())
		.collect()
}

fn counters(t: &TestEngine, queue: QueueId, partition: Partition) -> QueuePartitionCounters {
	let store = t.inner().single().read_store();
	SingleVersionGet::get(&store, &system_ctx(), &[QueuePartitionKey::encoded(queue, partition)])
		.unwrap()
		.pop()
		.flatten()
		.map(|stored| decode_queue_partition_counters(EncodedPodRow::view(&stored.bytes)))
		.unwrap_or_default()
}

fn attempts(t: &TestEngine, queue: QueueId) -> Vec<(QueueAttemptKey, QueueAttemptRecord)> {
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let stream = txn
		.range(QueueAttemptKey::queue_scan(queue), reifydb_transaction_api::multi::RangeScope::All, 1024)
		.unwrap();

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

fn claim_one(t: &TestEngine, worker: &str) -> String {
	let result_sets =
		t.command(&format!(r#"CALL queue::claim("{worker}", "test::jobs", 1, duration::seconds(30))"#));
	let result_set = result_sets.first().expect("claim must return a result set");
	assert_eq!(result_set.row_count(), 1, "expected exactly one claimed item");
	match typed_columns(&result_set.layout, &result_set.rows)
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

fn status_of(result_sets: &[ResultSet]) -> String {
	match typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == "status")
		.unwrap()
		.2[0]
	.clone()
	{
		Value::Utf8(s) => s,
		other => panic!("status must be Utf8, got {other:?}"),
	}
}

fn ack(t: &TestEngine, token: &str) -> String {
	status_of(&t.command(&format!(r#"CALL queue::ack("{token}")"#)))
}

fn fail(t: &TestEngine, token: &str) -> String {
	status_of(&t.command(&format!(r#"CALL queue::fail("{token}", none)"#)))
}

fn claimable(t: &TestEngine) -> usize {
	TestEngine::row_count(&t.command(r#"CALL queue::claim("probe", "test::jobs", 10, duration::seconds(30))"#))
}

fn replay(t: &TestEngine, item: u64) -> Vec<ResultSet> {
	t.command(&format!(r#"CALL queue::replay("test::jobs", {item})"#))
}

fn utf8_of(result_sets: &[ResultSet], column: &str) -> String {
	match typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(name, _, _)| name == column)
		.unwrap()
		.2[0]
	.clone()
	{
		Value::Utf8(s) => s,
		other => panic!("{column} must be Utf8, got {other:?}"),
	}
}

fn kill(t: &TestEngine) {
	t.command(&format!(r#"CALL queue::kill("{}", none)"#, claim_one(t, "w1")));
}

#[test]
fn test_replay_returns_a_dead_item_to_the_ready_set() {
	// This is the whole purpose of the procedure: a dead item is unreachable by every other path in
	// the primitive, so without a working replay an operator who fixed the downstream cause has no
	// way to get the work to run. Both halves must hold - the state record flips to ready AND a due
	// entry appears, because claim scans the due index and never looks at state records on its own.
	// A replay that set only the status would silently produce an item that is ready forever and
	// never delivered.
	let t = engine_with_queue(ONE_PARTITION);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	kill(&t);
	assert_eq!(state_of(&t, queue).status, QueueItemStatus::Dead);
	let item = states(&t, queue)[0].0.row;

	replay(&t, item.0);

	assert_eq!(state_of(&t, queue).status, QueueItemStatus::Ready);
	assert_eq!(dues(&t, queue).len(), 1, "a revived item needs a due entry or no claim will ever find it");
	assert_eq!(claimable(&t), 1, "the point of replay is that the item runs again");
}

#[test]
fn test_replay_reports_what_it_did() {
	// An operator drives this by hand, one item at a time. The result is the only confirmation they
	// get, so it must name the item that moved and the state it moved to rather than an empty
	// success.
	let t = engine_with_queue(ONE_PARTITION);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	kill(&t);
	let item = states(&t, queue)[0].0.row;

	let result_sets = replay(&t, item.0);

	assert_eq!(utf8_of(&result_sets, "queue"), "test::jobs");
	assert_eq!(utf8_of(&result_sets, "state"), "ready");
	match typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == "item")
		.unwrap()
		.2[0]
	.clone()
	{
		Value::Uint64(v) => assert_eq!(v, item.0),
		other => panic!("item must be Uint64, got {other:?}"),
	}
}

#[test]
fn test_replay_rebases_the_retry_budget_instead_of_rewinding_the_attempt_counter() {
	// budget_base is the entire mechanism that makes "a fresh budget" and "an intact history"
	// compatible. Attempt numbers key the attempt records, so rewinding attempt to 0 would collide
	// with the first life's records and destroy the audit trail; leaving budget_base alone would
	// hand back an item whose budget is already spent. Only moving budget_base up to the current
	// attempt does both.
	let t = engine_with_queue(TWO_ATTEMPTS);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	kill(&t);
	let item = states(&t, queue)[0].0.row;
	assert_eq!(state_of(&t, queue).attempt, 1);
	assert_eq!(state_of(&t, queue).budget_base, 0);

	replay(&t, item.0);

	let state = state_of(&t, queue);
	assert_eq!(state.attempt, 1, "the attempt counter must keep climbing or attempt keys collide");
	assert_eq!(state.budget_base, 1, "the new life's budget starts counting from the attempt it was revived at");
}

#[test]
fn test_a_replayed_item_gets_its_whole_budget_back_and_not_one_attempt() {
	// The behavioural half of budget_base, and the mutation this pins: with budget_base left at 0 a
	// replayed item would exhaust immediately on its very next failure, so replay would buy the
	// operator exactly one retry instead of the declared budget of two. The item must survive its
	// first post-replay failure and only die on the second.
	let t = engine_with_queue(TWO_ATTEMPTS);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");

	fail(&t, &claim_one(&t, "w1"));
	t.mock_clock().advance_millis(10_000);
	fail(&t, &claim_one(&t, "w1"));
	assert_eq!(state_of(&t, queue).status, QueueItemStatus::Dead, "the first life spends both attempts");
	let item = states(&t, queue)[0].0.row;

	replay(&t, item.0);

	fail(&t, &claim_one(&t, "w1"));
	assert_eq!(
		state_of(&t, queue).status,
		QueueItemStatus::Ready,
		"the third attempt is the first of the new life and must be retried, not buried"
	);

	t.mock_clock().advance_millis(60_000);
	fail(&t, &claim_one(&t, "w1"));
	assert_eq!(state_of(&t, queue).status, QueueItemStatus::Dead, "the new budget is finite too");
	assert_eq!(state_of(&t, queue).attempt, 4);
}

#[test]
fn test_replay_keeps_every_attempt_record_of_the_previous_life() {
	// Replay exists to re-run work that already failed, which is exactly the work whose history an
	// operator needs afterwards. Nothing may be overwritten or renumbered: the first life's records
	// stay readable and the new attempt lands on a fresh key beside them.
	let t = engine_with_queue(TWO_ATTEMPTS);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	t.command(&format!(r#"CALL queue::kill("{}", "gave up")"#, claim_one(&t, "worker-a")));
	let item = states(&t, queue)[0].0.row;

	replay(&t, item.0);
	ack(&t, &claim_one(&t, "worker-b"));

	// Key components are stored bitwise-inverted, so a forward scan of the attempt keyspace returns
	// the newest attempt first. Sort by attempt so this test pins the history rather than the scan
	// direction, which belongs to the key encoding and is exercised elsewhere.
	let mut recorded = attempts(&t, queue);
	recorded.sort_by_key(|(key, _)| key.attempt);

	assert_eq!(recorded.len(), 2, "the first life's record must survive replay");
	assert_eq!(recorded[0].0.attempt, 1);
	assert_eq!(recorded[0].1.worker, "worker-a");
	assert_eq!(recorded[0].1.response.as_deref(), Some("gave up"), "the original failure detail must be intact");
	assert_eq!(recorded[1].0.attempt, 2);
	assert_eq!(recorded[1].1.worker, "worker-b");
}

#[test]
fn test_replay_leaves_no_trace_of_the_previous_life_in_the_scheduling_state() {
	// lease_deadline and backoff_until both describe a life that has ended. Neither is load-bearing
	// once the status is ready - the lease timeout task only looks at leased items and the next backoff is
	// computed from the attempt count - but a revived item that still advertises a lease deadline
	// and a backoff instant misreports itself to every introspection path, and the stale backoff
	// would be what the due entry is placed at.
	let t = engine_with_queue(TWO_ATTEMPTS);
	t.mock_clock().set_millis(0);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	fail(&t, &claim_one(&t, "w1"));
	t.mock_clock().advance_millis(10_000);
	fail(&t, &claim_one(&t, "w1"));
	let dead = state_of(&t, queue);
	assert!(dead.backoff_until.is_some(), "the fixture must actually leave a backoff behind");
	let item = states(&t, queue)[0].0.row;

	replay(&t, item.0);

	let state = state_of(&t, queue);
	assert_eq!(state.lease_deadline, None);
	assert_eq!(state.backoff_until, None);
	assert_eq!(dues(&t, queue)[0].due, state.due(), "the due entry must name the instant state.due() reports");
}

#[test]
fn test_replay_preserves_the_caller_declared_not_before() {
	// not_before is the caller's scheduling instruction, not a retry artefact. Clearing it on replay
	// would let a revived item run before the instant the caller said it may.
	let t = engine_with_queue(ONE_PARTITION);
	t.mock_clock().set_millis(0);
	t.command(r#"INSERT test::jobs [{ id: 1 }] WITH { not_before: datetime::from_epoch_millis(5000) }"#);
	let queue = queue_id(&t, "jobs");
	t.mock_clock().set_millis(5_000);
	kill(&t);
	let item = states(&t, queue)[0].0.row;

	replay(&t, item.0);

	let state = state_of(&t, queue);
	assert_eq!(state.not_before.map(|n| n.to_nanos()), Some(5_000_000_000));
	assert_eq!(dues(&t, queue)[0].due.to_nanos(), 5_000_000_000);
}

#[test]
fn test_replay_returns_the_item_to_the_depth_counter() {
	// depth is what step 7 will report as backlog and what an operator watches to know work is
	// pending. A dead item is not backlog; a replayed one is. Skipping the increment would leave a
	// queue reporting an empty backlog while holding claimable work, and the following claim would
	// then drive depth negative if it were not saturating.
	let t = engine_with_queue(ONE_PARTITION);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	kill(&t);
	assert_eq!(counters(&t, queue, Queue::UNPARTITIONED).depth, 0, "a dead item is not backlog");
	assert_eq!(counters(&t, queue, Queue::UNPARTITIONED).in_flight, 0);
	let item = states(&t, queue)[0].0.row;

	replay(&t, item.0);

	assert_eq!(counters(&t, queue, Queue::UNPARTITIONED).depth, 1);
	assert_eq!(counters(&t, queue, Queue::UNPARTITIONED).in_flight, 0, "replay must not fake a lease");

	claim_one(&t, "w1");
	assert_eq!(counters(&t, queue, Queue::UNPARTITIONED).depth, 0);
	assert_eq!(counters(&t, queue, Queue::UNPARTITIONED).in_flight, 1);
}

#[test]
fn test_replay_finds_an_item_in_any_partition() {
	// The caller only knows the item number, so a lookup checking only the unpartitioned slot must fail here.
	let t = engine_with_queue("CREATE QUEUE test::jobs { id: int32 } WITH { partition: { by: { id } }, fifo: {} }");
	for id in 1..=16 {
		t.command(&format!("INSERT test::jobs [{{ id: {id} }}]"));
	}
	let queue = queue_id(&t, "jobs");

	let placed = states(&t, queue);
	let (key, _) = placed
		.iter()
		.find(|(key, _)| key.partition != Queue::UNPARTITIONED)
		.expect("a partitioned queue must place its items by value hash");
	let (partition, item) = (key.partition.clone(), key.row);

	let token = t
		.command(r#"CALL queue::claim("w1", "test::jobs", 16, duration::seconds(30))"#)
		.first()
		.map(|result_set| {
			let index = row_values(&result_set.layout, &result_set.rows, SystemColumn::RowNumbers.name())
				.into_iter()
				.map(|value| match value {
					Value::Uint64(rownum) => RowNumber(rownum),
					other => panic!("a row number must be a uint64, got {other:?}"),
				})
				.position(|row| row == item)
				.expect("every inserted item must be claimable");
			match typed_columns(&result_set.layout, &result_set.rows)
				.into_iter()
				.find(|(column, _, _)| column == "token")
				.unwrap()
				.2[index]
				.clone()
			{
				Value::Utf8(t) => t,
				other => panic!("token must be Utf8, got {other:?}"),
			}
		})
		.unwrap();
	t.command(&format!(r#"CALL queue::kill("{token}", none)"#));

	replay(&t, item.0);

	let revived = states(&t, queue)
		.into_iter()
		.find(|(key, _)| key.row == item)
		.expect("the item must still have scheduling state");
	assert_eq!(revived.0.partition, partition, "replay must not move an item to another partition");
	assert_eq!(revived.1.status, QueueItemStatus::Ready);
	assert_eq!(counters(&t, queue, partition).depth, 1);
}

#[test]
fn test_replay_of_a_leased_item_is_refused_without_touching_it() {
	// A leased item is being worked on right now. Reviving it would put a second copy of the same
	// work into the ready set while the first holder is still running, which is the duplicate
	// delivery the whole lease mechanism exists to prevent.
	let t = engine_with_queue(ONE_PARTITION);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	claim_one(&t, "w1");
	let item = states(&t, queue)[0].0.row;
	let before = state_of(&t, queue);

	let err = t.command_err(&format!(r#"CALL queue::replay("test::jobs", {})"#, item.0));

	assert!(err.contains("QUEUE_005"), "{err}");
	assert!(err.contains("leased"), "{err}");
	assert_eq!(state_of(&t, queue), before, "a refused replay must change nothing");
	assert_eq!(dues(&t, queue).len(), 0, "a refused replay must not add a due entry");
	assert_eq!(counters(&t, queue, Queue::UNPARTITIONED).depth, 0);
}

#[test]
fn test_replay_of_a_finished_item_is_refused() {
	// Done is terminal by contract - an ok ack promises the work will never run again. Replaying it
	// would re-execute an effect the caller was told had completed exactly once.
	let t = engine_with_queue(ONE_PARTITION);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	ack(&t, &claim_one(&t, "w1"));
	let item = states(&t, queue)[0].0.row;

	let err = t.command_err(&format!(r#"CALL queue::replay("test::jobs", {})"#, item.0));

	assert!(err.contains("QUEUE_005"), "{err}");
	assert_eq!(state_of(&t, queue).status, QueueItemStatus::Done);
}

#[test]
fn test_replaying_the_same_item_twice_is_refused_the_second_time() {
	// Replay is not idempotent and must not pretend to be: the second call finds a ready item. If it
	// succeeded anyway it would increment depth again and write a second due entry, so the item
	// would be counted twice and could be delivered twice.
	let t = engine_with_queue(ONE_PARTITION);
	t.command("INSERT test::jobs [{ id: 1 }]");
	let queue = queue_id(&t, "jobs");
	kill(&t);
	let item = states(&t, queue)[0].0.row;
	replay(&t, item.0);

	let err = t.command_err(&format!(r#"CALL queue::replay("test::jobs", {})"#, item.0));

	assert!(err.contains("QUEUE_005"), "{err}");
	assert!(err.contains("ready"), "{err}");
	assert_eq!(
		counters(&t, queue, Queue::UNPARTITIONED).depth,
		1,
		"the refused second replay must not count the item twice"
	);
	assert_eq!(dues(&t, queue).len(), 1);
}

#[test]
fn test_replay_of_an_unknown_item_is_refused() {
	// The item number comes from a human reading a dashboard, so typos are the common case. It is
	// also the same answer an item swept by expiry gives, because expiry removes the
	// scheduling state - that is the documented end of an item's replay window, not a bug.
	let t = engine_with_queue(ONE_PARTITION);
	t.command("INSERT test::jobs [{ id: 1 }]");

	let err = t.command_err(r#"CALL queue::replay("test::jobs", 9999)"#);

	assert!(err.contains("QUEUE_004"), "{err}");
}

#[test]
fn test_replay_of_an_unknown_queue_is_refused() {
	// Resolution happens before anything is probed. Falling through to the item lookup would report
	// a missing item for a queue that does not exist, sending the operator after the wrong problem.
	let t = engine_with_queue(ONE_PARTITION);

	let err = t.command_err(r#"CALL queue::replay("test::missing", 1)"#);

	assert!(err.contains("missing"), "{err}");
	assert!(!err.contains("QUEUE_004"), "a missing queue is not a missing item: {err}");
}

#[test]
fn test_replay_is_rejected_outside_a_command_transaction() {
	// The whole procedure is a durable write to the scheduling lane. Allowing it on the query lane
	// would report a revived item to the operator while changing nothing.
	let t = engine_with_queue(ONE_PARTITION);

	let err = t.query_err(r#"CALL queue::replay("test::jobs", 1)"#);

	assert!(err.contains("must run in a command transaction"), "{err}");
}

#[test]
fn test_replay_rejects_an_item_number_that_cannot_name_a_row() {
	// Row numbers start at 1. Accepting 0 or a negative would send a well-formed but meaningless key
	// into the partition probe and report "unknown item", hiding a caller bug behind a plausible
	// answer.
	let t = engine_with_queue(ONE_PARTITION);
	t.command("INSERT test::jobs [{ id: 1 }]");

	let err = t.command_err(r#"CALL queue::replay("test::jobs", 0)"#);

	assert!(err.contains("positive row number"), "{err}");
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, slice::from_ref, sync::Arc};

use reifydb_codec::{key::encoded::EncodedKeyRange, row::pod::EncodedPodRow};
use reifydb_core::{
	interface::{
		catalog::queue::{
			Queue, QueueItemState, QueueItemStatus, QueuePartitionCounters, decode_queue_item_state,
			decode_queue_partition_counters, encode_queue_partition_counters,
		},
		store::{SingleVersionGet, SingleVersionRange, SingleVersionRow},
	},
	key::{
		any::TaggedKey,
		queue::{QueueDueKey, QueueItemStateKey, QueueKeyActiveKey, QueuePartitionKey},
	},
};
use reifydb_engine::queue::hydrate::hydrate_queues;
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::{
	queue::scheduling::counters::queue_partition_counters, single::write::SingleWriteTransaction,
	transaction::Transaction,
};
use reifydb_value::value::{partition::Partition, row_number::RowNumber};

const KEYED: &str = "CREATE QUEUE test::jobs { id: int32, tenant: utf8 } WITH { fifo: { ordered_by: tenant } }";
const SCAN_LIMIT: u64 = 8192;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn engine_with_queue(declaration: &str) -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin(declaration);
	t
}

fn find_queue(t: &TestEngine, name: &str) -> Queue {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
	catalog.find_queue_by_name(&mut txn, namespace.id(), name).unwrap().unwrap()
}

fn scan(t: &TestEngine, range: EncodedKeyRange) -> Vec<SingleVersionRow> {
	let store = t.inner().single().read_store();
	let batch = SingleVersionRange::range_batch(&store, &system_ctx(), range, SCAN_LIMIT).unwrap();
	assert!(!batch.has_more, "the scan limit is too small to observe the whole keyspace under test");
	batch.items
}

fn states(t: &TestEngine, queue: &Queue) -> BTreeMap<RowNumber, QueueItemState> {
	scan(t, QueueItemStateKey::queue_scan(queue.id).encode())
		.iter()
		.map(|item| {
			let key = QueueItemStateKey::decode(&item.key).unwrap();
			(key.row, decode_queue_item_state(EncodedPodRow::view(&item.bytes)).unwrap())
		})
		.collect()
}

fn statuses(t: &TestEngine, queue: &Queue) -> BTreeMap<u64, QueueItemStatus> {
	states(t, queue).into_iter().map(|(row, state)| (row.0, state.status)).collect()
}

fn due_rows(t: &TestEngine, queue: &Queue) -> Vec<u64> {
	let mut rows: Vec<u64> = scan(t, QueueDueKey::queue_scan(queue.id).encode())
		.iter()
		.map(|item| QueueDueKey::decode(&item.key).unwrap().row.0)
		.collect();
	rows.sort_unstable();
	rows
}

fn chain_rows(t: &TestEngine, queue: &Queue) -> Vec<u64> {
	let mut rows: Vec<u64> = scan(t, QueueKeyActiveKey::queue_scan(queue.id).encode())
		.iter()
		.map(|item| QueueKeyActiveKey::decode(&item.key).unwrap().row.0)
		.collect();
	rows.sort_unstable();
	rows
}

fn partitions(t: &TestEngine, queue: &Queue) -> Vec<Partition> {
	queue_partition_counters(&system_ctx(), t.inner().single(), queue.id)
		.unwrap()
		.into_iter()
		.map(|(partition, _)| partition)
		.collect()
}

fn counters(t: &TestEngine, queue: &Queue, partition: Partition) -> QueuePartitionCounters {
	let store = t.inner().single().read_store();
	SingleVersionGet::get(&store, &system_ctx(), &[QueuePartitionKey::encoded(queue.id, partition)])
		.unwrap()
		.pop()
		.flatten()
		.map(|stored| decode_queue_partition_counters(EncodedPodRow::view(&stored.bytes)))
		.unwrap_or_default()
}

fn keys_in(t: &TestEngine, range: EncodedKeyRange) -> Vec<TaggedKey> {
	scan(t, range).into_iter().map(|item| TaggedKey::decode(&item.key).unwrap()).collect()
}

fn with_partition<F>(t: &TestEngine, queue: &Queue, partition: Partition, f: F)
where
	F: FnOnce(&mut SingleWriteTransaction<'_>),
{
	let single = t.inner().single();
	let lock_key = QueuePartitionKey::encoded(queue.id, partition.clone());
	let mut tx = single
		.begin_command_ranged(
			&system_ctx(),
			[&lock_key],
			vec![
				QueueItemStateKey::partition_scan(queue.id, partition.clone()).encode(),
				QueueDueKey::partition_scan(queue.id, partition.clone()).encode(),
				QueueKeyActiveKey::partition_scan(queue.id, partition).encode(),
			],
		)
		.unwrap();
	f(&mut tx);
	tx.commit().unwrap();
}

fn crash_before_handoff(t: &TestEngine, queue: &Queue) {
	for partition in partitions(t, queue) {
		let keys: Vec<TaggedKey> =
			keys_in(t, QueueItemStateKey::partition_scan(queue.id, partition.clone()).encode())
				.into_iter()
				.chain(keys_in(t, QueueDueKey::partition_scan(queue.id, partition.clone()).encode()))
				.chain(keys_in(
					t,
					QueueKeyActiveKey::partition_scan(queue.id, partition.clone()).encode(),
				))
				.collect();
		if keys.is_empty() {
			continue;
		}

		with_partition(t, queue, partition.clone(), |tx| {
			for key in &keys {
				tx.remove(from_ref(key)).unwrap();
			}
			tx.remove(from_ref(&QueuePartitionKey::new(queue.id, partition))).unwrap();
		});
	}
}

fn lose_items(t: &TestEngine, queue: &Queue, rows: &[u64], blocked_delta: u64) {
	let doomed: Vec<TaggedKey> =
		keys_in(t, QueueItemStateKey::partition_scan(queue.id, Queue::UNPARTITIONED).encode())
			.into_iter()
			.filter(|key| matches!(key, TaggedKey::QueueItemState(key) if rows.contains(&key.row.0)))
			.chain(keys_in(t, QueueDueKey::partition_scan(queue.id, Queue::UNPARTITIONED).encode())
				.into_iter()
				.filter(|key| matches!(key, TaggedKey::QueueDue(key) if rows.contains(&key.row.0))))
			.chain(keys_in(t, QueueKeyActiveKey::partition_scan(queue.id, Queue::UNPARTITIONED).encode())
				.into_iter()
				.filter(
					|key| matches!(key, TaggedKey::QueueKeyActive(key) if rows.contains(&key.row.0)),
				))
			.collect();

	let mut counters = counters(t, queue, Queue::UNPARTITIONED);
	counters.depth -= rows.len() as u64;
	counters.blocked_keys -= blocked_delta;

	with_partition(t, queue, Queue::UNPARTITIONED, |tx| {
		for key in &doomed {
			tx.remove(from_ref(key)).unwrap();
		}
		tx.set(vec![(
			QueuePartitionKey::new(queue.id, Queue::UNPARTITIONED),
			encode_queue_partition_counters(&counters),
		)])
		.unwrap();
	});
}

fn claim(t: &TestEngine, worker: &str, count_max: u32) -> usize {
	TestEngine::row_count(&t.command(&format!(
		r#"CALL queue::claim("{worker}", "test::jobs", {count_max}, duration::seconds(30))"#
	)))
}

#[test]
fn test_hydration_exposes_the_oldest_item_of_a_key_not_the_newest() {
	let t = engine_with_queue(KEYED);
	t.command(r#"INSERT test::jobs [{ id: 1, tenant: "a" }, { id: 2, tenant: "a" }, { id: 3, tenant: "a" }]"#);
	let queue = find_queue(&t, "jobs");
	crash_before_handoff(&t, &queue);

	assert_eq!(hydrate_queues(t.inner()).unwrap(), 3);

	assert_eq!(statuses(&t, &queue)[&1], QueueItemStatus::Ready, "the oldest item must be the exposed head");
	assert_eq!(statuses(&t, &queue)[&2], QueueItemStatus::Parked);
	assert_eq!(statuses(&t, &queue)[&3], QueueItemStatus::Parked);
	assert_eq!(due_rows(&t, &queue), vec![1]);
}

#[test]
fn test_hydration_parks_recovered_items_behind_an_occupied_key() {
	let t = engine_with_queue(KEYED);
	t.command(r#"INSERT test::jobs [{ id: 1, tenant: "a" }, { id: 2, tenant: "b" }]"#);
	let queue = find_queue(&t, "jobs");

	t.command(r#"INSERT test::jobs [{ id: 3, tenant: "a" }, { id: 4, tenant: "c" }]"#);
	lose_items(&t, &queue, &[3, 4], 1);

	assert_eq!(hydrate_queues(t.inner()).unwrap(), 2, "only the two forgotten items are re-admitted");

	assert_eq!(statuses(&t, &queue)[&1], QueueItemStatus::Ready, "the untouched head keeps the key");
	assert_eq!(statuses(&t, &queue)[&3], QueueItemStatus::Parked, "its recovered sibling must park behind it");
	assert_eq!(statuses(&t, &queue)[&4], QueueItemStatus::Ready, "an empty key is exposed as usual");
	assert_eq!(due_rows(&t, &queue), vec![1, 2, 4]);
}

#[test]
fn test_hydration_of_an_untouched_queue_changes_nothing() {
	let t = engine_with_queue(KEYED);
	t.command(r#"INSERT test::jobs [{ id: 1, tenant: "a" }, { id: 2, tenant: "a" }, { id: 3, tenant: "b" }]"#);
	let queue = find_queue(&t, "jobs");
	assert_eq!(claim(&t, "w1", 1), 1, "one head is leased across the restart");

	let before_states = states(&t, &queue);
	let before_dues = due_rows(&t, &queue);
	let before_chain = chain_rows(&t, &queue);
	let before_counters = counters(&t, &queue, Queue::UNPARTITIONED);

	assert_eq!(hydrate_queues(t.inner()).unwrap(), 0, "nothing is missing, so nothing is admitted");

	assert_eq!(states(&t, &queue), before_states);
	assert_eq!(due_rows(&t, &queue), before_dues);
	assert_eq!(chain_rows(&t, &queue), before_chain);
	assert_eq!(counters(&t, &queue, Queue::UNPARTITIONED), before_counters);
}

#[test]
fn test_hydration_rebuilds_the_chain_of_every_recovered_item() {
	let t = engine_with_queue(KEYED);
	t.command(r#"INSERT test::jobs [{ id: 1, tenant: "a" }, { id: 2, tenant: "a" }, { id: 3, tenant: "b" }]"#);
	let queue = find_queue(&t, "jobs");
	crash_before_handoff(&t, &queue);
	assert!(chain_rows(&t, &queue).is_empty(), "the crash image has no chain left");

	assert_eq!(hydrate_queues(t.inner()).unwrap(), 3);

	assert_eq!(chain_rows(&t, &queue), vec![1, 2, 3], "every pending item is back in its key's chain");
	assert_eq!(counters(&t, &queue, Queue::UNPARTITIONED).depth, 3);
	assert_eq!(counters(&t, &queue, Queue::UNPARTITIONED).blocked_keys, 1, "tenant a blocks, tenant b does not");
}

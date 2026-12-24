// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::Arc};

use reifydb::{
	core::interface::store::{SingleVersionGet, SingleVersionRange},
	model::{
		interface::catalog::{
			id::buffer::QueueId,
			queue::{Queue, decode_queue_partition_counters},
		},
		key::{
			any::TaggedKey,
			queue::{QueueDueKey, QueueItemStateKey, QueuePartitionKey},
		},
	},
	runtime::context::{RuntimeContext, transaction::TransactionContext},
	transaction::transaction::Transaction,
};
use reifydb_codec::{key::encoded::EncodedKeyRange, row::pod::EncodedPodRow};
use reifydb_testing::{db::TestDb, prelude::*, tempdir::temp_dir};
use reifydb_value::value::{identity::IdentityId, partition::Partition};

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn queue_id(db: &TestDb, name: &str) -> QueueId {
	let engine = db.engine();
	let catalog = engine.catalog();
	let mut query = engine.begin_query(IdentityId::root()).unwrap();
	let mut txn = Transaction::Query(&mut query);
	let namespace = catalog.find_namespace_by_name(&mut txn, "p").unwrap().unwrap();
	catalog.find_queue_by_name(&mut txn, namespace.id(), name).unwrap().unwrap().id
}

fn keys(db: &TestDb, range: EncodedKeyRange) -> Vec<TaggedKey> {
	let store = db.engine().single().read_store();
	SingleVersionRange::range_batch(&store, &system_ctx(), range, 1024)
		.unwrap()
		.items
		.iter()
		.map(|item| TaggedKey::decode(&item.key).unwrap())
		.collect()
}

fn depth(db: &TestDb, queue: QueueId, partition: Partition) -> u64 {
	let store = db.engine().single().read_store();
	SingleVersionGet::get(&store, &system_ctx(), &[QueuePartitionKey::encoded(queue, partition)])
		.unwrap()
		.pop()
		.flatten()
		.map(|stored| decode_queue_partition_counters(EncodedPodRow::view(&stored.bytes)).depth)
		.unwrap_or_default()
}

fn wipe_scheduling(db: &TestDb, queue: QueueId) {
	let state_keys = keys(db, QueueItemStateKey::partition_scan(queue, &Queue::UNPARTITIONED).encode());
	let due_keys = keys(db, QueueDueKey::partition_scan(queue, &Queue::UNPARTITIONED).encode());

	let single = db.engine().single();
	let lock = QueuePartitionKey::new(queue, Queue::UNPARTITIONED);
	let lock_key = lock.encode();
	let mut tx = single
		.begin_command_ranged(
			&system_ctx(),
			[&lock_key],
			vec![
				QueueItemStateKey::partition_scan(queue, &Queue::UNPARTITIONED).encode(),
				QueueDueKey::partition_scan(queue, &Queue::UNPARTITIONED).encode(),
			],
		)
		.unwrap();
	for key in state_keys.iter().chain(due_keys.iter()) {
		tx.remove(from_ref(key)).unwrap();
	}
	tx.remove(from_ref(&lock)).unwrap();
	tx.commit().unwrap();
}

#[test]
fn scheduling_state_is_rebuilt_after_a_sqlite_reopen() {
	// Engine-level hydration tests call hydrate_queues directly and so cannot notice that the
	// Bootloader never calls it. This is the only test that fails if the boot wiring is dropped,
	// and without that wiring every item whose handoff a crash swallowed stays unclaimable
	// forever.
	temp_dir(|dir| {
		let path = dir.join("queue_hydrate_reopen.reifydb");

		{
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);
			db.admin("create namespace p; create queue p::jobs { id: int32 } with { fifo: {} };");
			db.command("insert p::jobs [{ id: 1 }, { id: 2 }];");

			let queue = queue_id(&db, "jobs");
			assert_eq!(
				keys(&db, QueueItemStateKey::partition_scan(queue, &Queue::UNPARTITIONED).encode())
					.len(),
				2
			);

			wipe_scheduling(&db, queue);
			assert!(keys(&db, QueueItemStateKey::partition_scan(queue, &Queue::UNPARTITIONED).encode())
				.is_empty());

			db.stop();
		}

		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		let queue = queue_id(&db, "jobs");

		assert_eq!(
			keys(&db, QueueItemStateKey::partition_scan(queue, &Queue::UNPARTITIONED).encode()).len(),
			2,
			"boot must re-admit both items"
		);
		assert_eq!(keys(&db, QueueDueKey::partition_scan(queue, &Queue::UNPARTITIONED).encode()).len(), 2);
		assert_eq!(depth(&db, queue, Queue::UNPARTITIONED), 2);

		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_reopen_over_intact_state_changes_nothing() {
	// Hydration runs on every boot, so the healthy path has to be a no-op. A second admission
	// would add a duplicate due entry and inflate depth on each restart, and the queue would
	// deliver the same item twice.
	temp_dir(|dir| {
		let path = dir.join("queue_hydrate_reopen_intact.reifydb");

		{
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);
			db.admin("create namespace p; create queue p::jobs { id: int32 } with { fifo: {} };");
			db.command("insert p::jobs [{ id: 1 }, { id: 2 }];");
			db.stop();
		}

		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		let queue = queue_id(&db, "jobs");

		assert_eq!(
			keys(&db, QueueItemStateKey::partition_scan(queue, &Queue::UNPARTITIONED).encode()).len(),
			2,
			"one state record per item"
		);
		assert_eq!(
			keys(&db, QueueDueKey::partition_scan(queue, &Queue::UNPARTITIONED).encode()).len(),
			2,
			"one due entry per item"
		);
		assert_eq!(depth(&db, queue, Queue::UNPARTITIONED), 2, "depth must not be inflated by the boot pass");

		db.stop();
		Ok(())
	})
	.unwrap();
}

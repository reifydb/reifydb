// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, Mutex};

use reifydb_codec::row::shape::id::RowShapeId;
use reifydb_model::{
	common::TimeSource,
	delta::{Delta, SetPre},
	interface::catalog::{
		id::{buffer::QueueId, object::NamespaceId},
		partition::PartitionColumn,
		queue::{QueueDispatch, QueueDone, QueueRetry},
	},
	key::{any::TaggedKey, row::RowKey},
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::interceptor::{WithInterceptors, transaction::post_commit};
use reifydb_transaction_impl::multi::transaction::write::api::MultiWriteStorage;
use reifydb_value::util::cowvec::CowVec;

use super::*;

fn queue() -> Queue {
	Queue {
		id: QueueId(3),
		namespace: NamespaceId(1),
		name: "q".to_string(),
		columns: vec![],
		row_shape: RowShapeId(1),
		partition_by: vec![PartitionColumn::stored("tenant")],
		dispatch: QueueDispatch::default(),
		deduplicate: None,
		done: QueueDone::default(),
		retry: QueueRetry::default(),
		time: TimeSource::Processing,
	}
}

fn row(number: u64, partition: u8) -> QueueInsertRow {
	QueueInsertRow {
		row_number: RowNumber(number),
		partition: Partition::from_encoded(&[partition]),
		key_hash: Some(number),
		not_before: None,
		encoded: EncodedBytes(CowVec::new(vec![number as u8])),
	}
}

#[test]
fn a_queue_row_is_written_absent_under_the_plain_row_key_whatever_its_partition() {
	let mut txn = create_test_admin_transaction();
	txn.insert_queue(&queue(), &[row(1, 7), row(2, 8)]).unwrap();
	for (number, value) in [(1, 1u8), (2, 2u8)] {
		let key: TaggedKey = RowKey::new(QueueId(3), RowNumber(number)).into();
		let delta = txn.cmd.as_ref().unwrap().pending_writes().get(&key).unwrap().delta.clone();
		assert!(
			matches!(
				&delta,
				Delta::Set { pre: SetPre::Absent, bytes, .. }
					if *bytes == EncodedBytes(CowVec::new(vec![value]))
			),
			"a queue insert must tell commit log no row existed, got {delta:?}"
		);
	}
}

#[test]
fn an_empty_insert_touches_no_transaction_so_it_succeeds_on_a_finished_one() {
	let mut txn = create_test_admin_transaction();
	txn.rollback().unwrap();
	txn.insert_queue(&queue(), &[]).unwrap();
}

#[test]
fn the_caller_tracks_one_queue_insert_per_row_with_its_partition_and_only_on_a_non_empty_insert() {
	let seen: Arc<Mutex<Vec<(u64, Partition, Option<u64>)>>> = Arc::new(Mutex::new(Vec::new()));
	let mut txn = create_test_admin_transaction();
	let log = seen.clone();
	txn.post_commit_interceptors().add(Arc::new(post_commit(move |ctx| {
		for change in &ctx.row_changes {
			if let RowChange::QueueInsert(row) = change {
				log.lock().unwrap().push((row.row_number.0, row.partition.clone(), row.key_hash));
			}
		}
		Ok(())
	})));
	txn.insert_queue(&queue(), &[]).unwrap();
	txn.insert_queue(&queue(), &[row(1, 7), row(2, 8)]).unwrap();
	txn.commit().unwrap();
	assert_eq!(
		*seen.lock().unwrap(),
		vec![(1, Partition::from_encoded(&[7]), Some(1)), (2, Partition::from_encoded(&[8]), Some(2))]
	);
}

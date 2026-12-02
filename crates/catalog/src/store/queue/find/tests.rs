// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::TimeSource,
	interface::catalog::{
		id::{buffer::QueueId, object::NamespaceId},
		queue::{QueueDispatch, QueueDone, QueueRetry},
	},
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::fragment::Fragment;

use crate::{CatalogStore, store::queue::create::QueueToCreate, test_utils::ensure_test_namespace};

fn create(txn: &mut AdminTransaction, name: &str) -> QueueId {
	let namespace = ensure_test_namespace(txn);
	CatalogStore::create_queue(
		txn,
		QueueToCreate {
			name: Fragment::internal(name),
			namespace: namespace.id(),
			columns: vec![],
			partition_by: vec![],
			dispatch: QueueDispatch::Fifo {
				ordered_by: None,
			},
			done: QueueDone::default(),
			retry: QueueRetry::default(),
			deduplicate: None,
			time: TimeSource::Processing,
		},
	)
	.unwrap()
	.id
}

#[test]
fn test_find_queue_by_id() {
	let mut txn = create_test_admin_transaction();
	let id = create(&mut txn, "jobs");

	let found = CatalogStore::find_queue(&mut Transaction::Admin(&mut txn), id).unwrap().unwrap();

	assert_eq!(found.id, id);
	assert_eq!(found.name, "jobs");
}

#[test]
fn test_find_queue_unknown_id_is_none() {
	let mut txn = create_test_admin_transaction();

	let found = CatalogStore::find_queue(&mut Transaction::Admin(&mut txn), QueueId(999)).unwrap();

	assert!(found.is_none());
}

#[test]
fn test_find_queue_by_name_is_namespace_scoped() {
	let mut txn = create_test_admin_transaction();
	let id = create(&mut txn, "jobs");
	let namespace = ensure_test_namespace(&mut txn);

	let found = CatalogStore::find_queue_by_name(&mut Transaction::Admin(&mut txn), namespace.id(), "jobs")
		.unwrap()
		.unwrap();
	assert_eq!(found.id, id);

	let elsewhere =
		CatalogStore::find_queue_by_name(&mut Transaction::Admin(&mut txn), NamespaceId(9999), "jobs").unwrap();
	assert!(elsewhere.is_none());
}

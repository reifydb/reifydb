// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::TimeSource,
	interface::catalog::{
		id::object::NamespaceId,
		queue::{QueueDispatch, QueueDone, QueueRetry},
	},
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::fragment::Fragment;

use crate::{
	CatalogStore,
	store::{namespace::create::NamespaceToCreate, queue::create::QueueToCreate},
	test_utils::ensure_test_namespace,
};

fn to_create(name: &str, namespace: NamespaceId) -> QueueToCreate {
	QueueToCreate {
		name: Fragment::internal(name),
		namespace,
		columns: vec![],
		partition_by: vec![],
		dispatch: QueueDispatch::Fifo {
			ordered_by: None,
		},
		done: QueueDone::default(),
		retry: QueueRetry::default(),
		deduplicate: None,
		time: TimeSource::Processing,
	}
}

#[test]
fn test_list_queues_empty() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);

	let queues = CatalogStore::list_queues(&mut Transaction::Admin(&mut txn)).unwrap();

	assert_eq!(queues.len(), 0);
}

#[test]
fn test_list_queues_filters_by_namespace() {
	let mut txn = create_test_admin_transaction();
	let first = ensure_test_namespace(&mut txn);
	let second = CatalogStore::create_namespace(
		&mut txn,
		NamespaceToCreate {
			namespace_fragment: None,
			name: "other".to_string(),
			local_name: "other".to_string(),
			parent_id: NamespaceId::ROOT,
			grpc: None,
			token: None,
		},
	)
	.unwrap();

	CatalogStore::create_queue(&mut txn, to_create("here", first.id())).unwrap();
	CatalogStore::create_queue(&mut txn, to_create("there", second.id())).unwrap();

	let all = CatalogStore::list_queues(&mut Transaction::Admin(&mut txn)).unwrap();
	assert_eq!(all.len(), 2);

	let scoped = CatalogStore::list_queues_in_namespace(&mut Transaction::Admin(&mut txn), first.id()).unwrap();
	assert_eq!(scoped.len(), 1);
	assert_eq!(scoped[0].name, "here");
}

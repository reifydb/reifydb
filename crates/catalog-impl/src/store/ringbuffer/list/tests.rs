// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::TimeSource,
	interface::catalog::id::{durability::Durability, object::NamespaceId},
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::fragment::Fragment;

use crate::{
	CatalogStore,
	store::{namespace::create::NamespaceToCreate, ringbuffer::create::RingBufferToCreate},
	test_utils::ensure_test_namespace,
};

#[test]
fn test_list_ringbuffers_empty() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);

	let buffers = CatalogStore::list_ringbuffers(&mut Transaction::Admin(&mut txn)).unwrap();

	assert_eq!(buffers.len(), 0);
}

#[test]
fn test_list_ringbuffers_multiple() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let buffer1 = RingBufferToCreate {
		namespace: namespace.id(),
		name: Fragment::internal("buffer1"),
		capacity: 100,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};
	CatalogStore::create_ringbuffer(&mut txn, buffer1).unwrap();

	let buffer2 = RingBufferToCreate {
		namespace: namespace.id(),
		name: Fragment::internal("buffer2"),
		capacity: 200,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};
	CatalogStore::create_ringbuffer(&mut txn, buffer2).unwrap();

	let buffers = CatalogStore::list_ringbuffers(&mut Transaction::Admin(&mut txn)).unwrap();

	assert_eq!(buffers.len(), 2);
	assert!(buffers.iter().any(|b| b.name == "buffer1"));
	assert!(buffers.iter().any(|b| b.name == "buffer2"));
}

#[test]
fn test_list_ringbuffers_different_namespaces() {
	let mut txn = create_test_admin_transaction();
	let namespace1 = ensure_test_namespace(&mut txn);

	let namespace2 = CatalogStore::create_namespace(
		&mut txn,
		NamespaceToCreate {
			namespace_fragment: None,
			name: "namespace2".to_string(),
			local_name: "namespace2".to_string(),
			parent_id: NamespaceId::ROOT,
			grpc: None,
			token: None,
		},
	)
	.unwrap();

	let buffer1 = RingBufferToCreate {
		namespace: namespace1.id(),
		name: Fragment::internal("buffer1"),
		capacity: 100,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};
	CatalogStore::create_ringbuffer(&mut txn, buffer1).unwrap();

	let buffer2 = RingBufferToCreate {
		namespace: namespace2.id(),
		name: Fragment::internal("buffer2"),
		capacity: 200,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};
	CatalogStore::create_ringbuffer(&mut txn, buffer2).unwrap();

	let all_buffers = CatalogStore::list_ringbuffers(&mut Transaction::Admin(&mut txn)).unwrap();
	assert_eq!(all_buffers.len(), 2);

	let buffer1_entry = all_buffers.iter().find(|b| b.name == "buffer1").expect("buffer1 should exist");
	assert_eq!(buffer1_entry.namespace, namespace1.id());

	let buffer2_entry = all_buffers.iter().find(|b| b.name == "buffer2").expect("buffer2 should exist");
	assert_eq!(buffer2_entry.namespace, namespace2.id());
}

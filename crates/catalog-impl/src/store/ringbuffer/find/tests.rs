// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		id::{buffer::RingBufferId, durability::Durability, object::NamespaceId},
		ringbuffer::{PartitionedMetadata, RingBufferMetadata, encode_ringbuffer_metadata},
	},
	key::ringbuffer::RingBufferMetadataKey,
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, partition::Partition, value_type::ValueType},
};

use crate::{
	CatalogStore,
	store::{
		namespace::create::NamespaceToCreate,
		primary_key::create::PrimaryKeyToCreate,
		ringbuffer::create::{RingBufferColumnToCreate, RingBufferToCreate},
	},
	test_utils::{ensure_test_namespace, ensure_test_ringbuffer},
};

#[test]
fn a_point_partition_read_answers_what_the_listed_partition_answers() {
	let mut txn = create_test_admin_transaction();
	let ringbuffer = ensure_test_ringbuffer(&mut txn);
	let filled = RingBufferMetadata {
		count: 5,
		head: 2,
	};
	let emptied = RingBufferMetadata {
		count: 0,
		head: 7,
	};
	let mut tx = Transaction::Admin(&mut txn);
	tx.set(vec![
		(
			RingBufferMetadataKey::of(ringbuffer.id, Some(Partition::from_encoded(&[9]))).into(),
			encode_ringbuffer_metadata(&filled).into_bytes(),
		),
		(
			RingBufferMetadataKey::of(ringbuffer.id, Some(Partition::from_encoded(&[3]))).into(),
			encode_ringbuffer_metadata(&emptied).into_bytes(),
		),
	])
	.unwrap();
	let listed = CatalogStore::list_ringbuffer_partitions(&mut tx, ringbuffer.id.into()).unwrap();

	for partition in [Partition::from_encoded(&[9]), Partition::from_encoded(&[3]), Partition::from_encoded(&[8])] {
		let point = CatalogStore::find_ringbuffer_partition(&mut tx, ringbuffer.id.into(), partition.clone())
			.unwrap();
		let from_list = listed.iter().find(|entry| entry.partition.as_ref() == Some(&partition)).cloned();
		assert_eq!(point, from_list, "{partition:?}");
	}
	assert_eq!(
		CatalogStore::find_ringbuffer_partition(&mut tx, ringbuffer.id.into(), Partition::from_encoded(&[9]))
			.unwrap(),
		Some(PartitionedMetadata {
			metadata: filled,
			partition: Some(Partition::from_encoded(&[9])),
		})
	);
}

#[test]
fn test_find_ringbuffer_exists() {
	let mut txn = create_test_admin_transaction();
	let ringbuffer = ensure_test_ringbuffer(&mut txn);

	let found = CatalogStore::find_ringbuffer(&mut Transaction::Admin(&mut txn), ringbuffer.id)
		.unwrap()
		.expect("Ring buffer should exist");

	assert_eq!(found.id, ringbuffer.id);
	assert_eq!(found.name, ringbuffer.name);
	assert_eq!(found.namespace, ringbuffer.namespace);
	assert_eq!(found.capacity, ringbuffer.capacity);
}

#[test]
fn test_find_ringbuffer_not_exists() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::find_ringbuffer(&mut Transaction::Admin(&mut txn), RingBufferId::persistent(999))
		.unwrap();

	assert!(result.is_none());
}

#[test]
fn test_find_ringbuffer_by_name_exists() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let to_create = RingBufferToCreate {
		namespace: namespace.id(),
		name: Fragment::internal("trades_buffer"),
		capacity: 200,
		columns: vec![RingBufferColumnToCreate {
			name: Fragment::internal("symbol"),
			fragment: Fragment::None,
			constraint: TypeConstraint::of(ValueType::Utf8),
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		}],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};

	let created = CatalogStore::create_ringbuffer(&mut txn, to_create).unwrap();

	let found = CatalogStore::find_ringbuffer_by_name(
		&mut Transaction::Admin(&mut txn),
		namespace.id(),
		"trades_buffer",
	)
	.unwrap()
	.expect("Should find ring buffer by name");

	assert_eq!(found.id, created.id);
	assert_eq!(found.name, "trades_buffer");
	assert_eq!(found.capacity, 200);
	assert_eq!(found.columns.len(), 1);
}

#[test]
fn test_find_ringbuffer_by_name_not_exists() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let result = CatalogStore::find_ringbuffer_by_name(
		&mut Transaction::Admin(&mut txn),
		namespace.id(),
		"nonexistent_buffer",
	)
	.unwrap();

	assert!(result.is_none());
}

#[test]
fn test_find_ringbuffer_by_name_different_namespace() {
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

	let to_create = RingBufferToCreate {
		namespace: namespace1.id(),
		name: Fragment::internal("shared_name"),
		capacity: 50,
		columns: vec![],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};

	CatalogStore::create_ringbuffer(&mut txn, to_create).unwrap();

	let result = CatalogStore::find_ringbuffer_by_name(
		&mut Transaction::Admin(&mut txn),
		namespace2.id(),
		"shared_name",
	)
	.unwrap();

	assert!(result.is_none());

	let found = CatalogStore::find_ringbuffer_by_name(
		&mut Transaction::Admin(&mut txn),
		namespace1.id(),
		"shared_name",
	)
	.unwrap();

	assert!(found.is_some());
}

#[test]
fn test_find_ringbuffer_with_columns_and_primary_key() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let to_create = RingBufferToCreate {
		namespace: namespace.id(),
		name: Fragment::internal("pk_buffer"),
		capacity: 100,
		columns: vec![
			RingBufferColumnToCreate {
				name: Fragment::internal("id"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Uint64),
				properties: vec![],
				auto_increment: true,
				dictionary_id: None,
			},
			RingBufferColumnToCreate {
				name: Fragment::internal("value"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Float64),
				properties: vec![],
				auto_increment: false,
				dictionary_id: None,
			},
		],
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	};

	let created = CatalogStore::create_ringbuffer(&mut txn, to_create).unwrap();

	let columns = CatalogStore::list_columns(&mut Transaction::Admin(&mut txn), created.id).unwrap();
	let pk_id = CatalogStore::create_primary_key(
		&mut txn,
		PrimaryKeyToCreate {
			object: created.id.into(),
			column_ids: vec![columns[0].id],
		},
	)
	.unwrap();

	let found = CatalogStore::find_ringbuffer(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("Ring buffer should exist");

	assert_eq!(found.columns.len(), 2);
	assert_eq!(found.columns[0].name, "id");
	assert!(found.columns[0].auto_increment);
	assert_eq!(found.columns[1].name, "value");
	assert!(found.primary_key.is_some());
	assert_eq!(found.primary_key.unwrap().id, pk_id);
}

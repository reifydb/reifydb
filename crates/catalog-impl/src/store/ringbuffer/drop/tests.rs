// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		id::{buffer::RingBufferId, durability::Durability},
		partition::PartitionColumn,
		ringbuffer::{RingBufferMetadata, encode_ringbuffer_metadata},
	},
	key::ringbuffer::RingBufferMetadataKey,
	partition::partition_of_exact_values,
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, constraint::TypeConstraint, value_type::ValueType},
};

use crate::{
	CatalogStore,
	store::ringbuffer::create::{RingBufferColumnToCreate, RingBufferToCreate},
	test_utils::{create_ringbuffer, ensure_test_namespace, ensure_test_ringbuffer},
};

#[test]
fn test_drop_ringbuffer() {
	let mut txn = create_test_admin_transaction();
	let created = ensure_test_ringbuffer(&mut txn);

	let found = CatalogStore::find_ringbuffer(&mut Transaction::Admin(&mut txn), created.id).unwrap();
	assert!(found.is_some());

	CatalogStore::drop_ringbuffer(&mut txn, created.id).unwrap();

	let found = CatalogStore::find_ringbuffer(&mut Transaction::Admin(&mut txn), created.id).unwrap();
	assert!(found.is_none());
}

#[test]
fn test_drop_nonexistent_ringbuffer() {
	let mut txn = create_test_admin_transaction();

	let non_existent = RingBufferId::persistent(999999);
	let result = CatalogStore::drop_ringbuffer(&mut txn, non_existent);
	assert!(result.is_ok());
}

#[test]
fn test_drop_ringbuffer_cleans_up_metadata() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);

	let rb = create_ringbuffer(
		&mut txn,
		"test_namespace",
		"meta_rb",
		100,
		&[
			RingBufferColumnToCreate {
				name: Fragment::internal("col_a"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Int32),
				properties: vec![],
				auto_increment: false,
				dictionary_id: None,
			},
			RingBufferColumnToCreate {
				name: Fragment::internal("col_b"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Utf8),
				properties: vec![],
				auto_increment: false,
				dictionary_id: None,
			},
		],
	);

	let columns = CatalogStore::list_columns(&mut Transaction::Admin(&mut txn), rb.id).unwrap();
	assert_eq!(columns.len(), 2);

	CatalogStore::drop_ringbuffer(&mut txn, rb.id).unwrap();

	let columns = CatalogStore::list_columns(&mut Transaction::Admin(&mut txn), rb.id).unwrap();
	assert!(columns.is_empty());

	let found = CatalogStore::find_ringbuffer(&mut Transaction::Admin(&mut txn), rb.id).unwrap();
	assert!(found.is_none());
}

#[test]
fn test_drop_ringbuffer_removes_all_partition_metadata() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let rb = CatalogStore::create_ringbuffer(
		&mut txn,
		RingBufferToCreate {
			name: Fragment::internal("partitioned_rb"),
			namespace: namespace.id(),
			columns: vec![RingBufferColumnToCreate {
				name: Fragment::internal("region"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Utf8),
				properties: vec![],
				auto_increment: false,
				dictionary_id: None,
			}],
			capacity: 10,
			partition_by: vec![PartitionColumn::stored("region")],
			time: TimeSource::Processing,
			durability: Durability::Persistent,
		},
	)
	.unwrap();

	for region in ["us", "eu"] {
		#[allow(clippy::disallowed_methods)]
		let partition = partition_of_exact_values(&[Value::Utf8(region.to_string())]).unwrap();
		let metadata = RingBufferMetadata {
			count: 3,
			head: 0,
		};
		Transaction::Admin(&mut txn)
			.set(vec![(
				RingBufferMetadataKey::of(rb.id, Some(partition)).into(),
				encode_ringbuffer_metadata(&metadata).into_bytes(),
			)])
			.unwrap();
	}

	let before = CatalogStore::list_ringbuffer_partitions(&mut Transaction::Admin(&mut txn), rb.id.into()).unwrap();
	assert_eq!(before.len(), 2);

	CatalogStore::drop_ringbuffer(&mut txn, rb.id).unwrap();

	let range = RingBufferMetadataKey::full_scan_for_storage(rb.id);
	let remaining: Vec<_> = Transaction::Admin(&mut txn).range(range, RangeScope::All, 4096).unwrap().collect();
	assert!(remaining.is_empty(), "expected no orphaned RingBufferMetadataKey entries after drop");
}

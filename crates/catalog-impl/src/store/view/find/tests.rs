// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	id::object::{NamespaceId, ViewId},
	partition::PartitionColumn,
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;

use crate::{
	CatalogStore,
	test_utils::{create_namespace, create_view, ensure_test_namespace},
};

#[test]
fn test_ok() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	create_view(&mut txn, "namespace_one", "view_one", &[]);
	create_view(&mut txn, "namespace_two", "view_two", &[]);
	create_view(&mut txn, "namespace_three", "view_three", &[]);

	let result = CatalogStore::find_view_by_name(&mut Transaction::Admin(&mut txn), NamespaceId(16387), "view_two")
		.unwrap()
		.unwrap();
	assert_eq!(result.id(), ViewId(16386));
	assert_eq!(result.namespace(), NamespaceId(16387));
	assert_eq!(result.name(), "view_two");
}

#[test]
fn test_empty() {
	let mut txn = create_test_admin_transaction();

	let result =
		CatalogStore::find_view_by_name(&mut Transaction::Admin(&mut txn), NamespaceId(16385), "some_view")
			.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_not_found_different_view() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	create_view(&mut txn, "namespace_one", "view_one", &[]);
	create_view(&mut txn, "namespace_two", "view_two", &[]);
	create_view(&mut txn, "namespace_three", "view_three", &[]);

	let result =
		CatalogStore::find_view_by_name(&mut Transaction::Admin(&mut txn), NamespaceId(16385), "view_four_two")
			.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_not_found_different_namespace() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	create_view(&mut txn, "namespace_one", "view_one", &[]);
	create_view(&mut txn, "namespace_two", "view_two", &[]);
	create_view(&mut txn, "namespace_three", "view_three", &[]);

	let result =
		CatalogStore::find_view_by_name(&mut Transaction::Admin(&mut txn), NamespaceId::DEFAULT, "view_two")
			.unwrap();
	assert!(result.is_none());
}

use reifydb_catalog_api::catalog::view::ViewStorage;
use reifydb_model::{
	interface::catalog::{id::buffer::QueueId, series::SeriesKey, storage::StorageId, view::View},
	key::catalog::object::{ViewQueueKey, ViewRingBufferKey},
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use crate::store::view::create::{ViewColumnToCreate, ViewToCreate};

fn create(txn: &mut AdminTransaction, name: &str, storage: ViewStorage) -> View {
	let namespace = ensure_test_namespace(txn);
	CatalogStore::create_deferred_view(
		txn,
		ViewToCreate {
			name: Fragment::internal(name),
			namespace: namespace.id(),
			columns: vec![ViewColumnToCreate {
				name: Fragment::internal("k"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Int64),
				dictionary_id: None,
			}],
			storage,
			sort: vec![],
		},
	)
	.unwrap()
}

fn has_side_row(txn: &mut AdminTransaction, view: &View) -> (bool, bool) {
	let ring = txn.get(&[ViewRingBufferKey::new(view.id()).into()]).unwrap().pop().flatten().is_some();
	let queue = txn.get(&[ViewQueueKey::new(view.id()).into()]).unwrap().pop().flatten().is_some();
	(ring, queue)
}

#[test]
fn a_ring_buffer_view_keeps_its_capacity_through_the_store() {
	let mut txn = create_test_admin_transaction();
	let created = create(
		&mut txn,
		"r",
		ViewStorage::RingBuffer {
			capacity: 777,
			partition_by: vec![],
		},
	);
	let found = CatalogStore::find_view(&mut Transaction::Admin(&mut txn), created.id()).unwrap().unwrap();
	let View::RingBuffer(view) = &found else {
		panic!("expected a ring buffer view, got {found:?}");
	};
	assert_eq!(view.capacity, 777);
	assert_eq!(has_side_row(&mut txn, &found), (true, false));
}

#[test]
fn table_and_series_views_write_no_side_row() {
	let mut txn = create_test_admin_transaction();
	let table = create(
		&mut txn,
		"t",
		ViewStorage::Table {
			partition_by: vec![],
		},
	);
	let series = create(
		&mut txn,
		"s",
		ViewStorage::Series {
			key: SeriesKey::Integer {
				column: "k".to_string(),
			},
			tag: None,
			partition_by: vec![],
		},
	);
	assert_eq!(has_side_row(&mut txn, &table), (false, false));
	assert_eq!(has_side_row(&mut txn, &series), (false, false));
}

#[test]
fn a_queue_view_without_its_queue_row_is_a_corrupt_catalog() {
	let mut txn = create_test_admin_transaction();
	let created = create(
		&mut txn,
		"q",
		ViewStorage::Queue {
			queue: QueueId(4321),
			partition_by: vec![],
		},
	);
	txn.remove(vec![(ViewQueueKey::new(created.id()).into(), None)]).unwrap();
	let error = CatalogStore::find_view(&mut Transaction::Admin(&mut txn), created.id()).unwrap_err();
	assert_eq!(error.0.code, "INTERNAL_ERROR");
}

#[test]
fn test_a_queue_view_row_keeps_its_queue_link_and_partition_through_the_store() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);
	let created = CatalogStore::create_deferred_view(
		&mut txn,
		ViewToCreate {
			name: Fragment::internal("q"),
			namespace: namespace.id(),
			columns: vec![ViewColumnToCreate {
				name: Fragment::internal("k"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Utf8),
				dictionary_id: None,
			}],
			storage: ViewStorage::Queue {
				queue: QueueId(4321),
				partition_by: vec![PartitionColumn::stored("k")],
			},
			sort: vec![],
		},
	)
	.unwrap();

	let found = CatalogStore::find_view(&mut Transaction::Admin(&mut txn), created.id()).unwrap().unwrap();
	let View::Queue(view) = &found else {
		panic!("expected a queue view, got {found:?}");
	};
	assert_eq!(view.queue, QueueId(4321));
	assert_eq!(view.partition_by, vec![PartitionColumn::stored("k")]);
	assert_eq!(found.storage_id(), StorageId::Queue(QueueId(4321)));
}

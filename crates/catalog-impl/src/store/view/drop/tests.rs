// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::view::ViewStorage;
use reifydb_model::{
	interface::catalog::id::{buffer::QueueId, object::ViewId},
	key::catalog::object::{ViewQueueKey, ViewRingBufferKey},
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use crate::{
	CatalogStore,
	store::view::create::{ViewColumnToCreate, ViewToCreate},
	test_utils::{create_namespace, create_view, ensure_test_namespace},
};

#[test]
fn dropping_a_ring_or_queue_view_removes_its_side_row() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);
	let mut created = Vec::new();
	for (name, storage) in [
		(
			"r",
			ViewStorage::RingBuffer {
				capacity: 8,
				partition_by: vec![],
			},
		),
		(
			"q",
			ViewStorage::Queue {
				queue: QueueId(4321),
				partition_by: vec![],
			},
		),
	] {
		let view = CatalogStore::create_deferred_view(
			&mut txn,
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
		.unwrap();
		created.push(view.id());
	}
	let ring = ViewRingBufferKey::new(created[0]).into();
	let queue = ViewQueueKey::new(created[1]).into();
	assert!(txn.get(&[ring, queue]).unwrap().iter().all(Option::is_some), "both side rows must exist first");

	for view in &created {
		CatalogStore::drop_view(&mut txn, *view).unwrap();
	}
	let ring = ViewRingBufferKey::new(created[0]).into();
	let queue = ViewQueueKey::new(created[1]).into();
	assert!(txn.get(&[ring, queue]).unwrap().iter().all(Option::is_none));
}

#[test]
fn test_drop_view() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	let ns = create_namespace(&mut txn, "test_ns");

	let created = create_view(&mut txn, "test_ns", "test_view", &[]);

	let found = CatalogStore::find_view_by_name(&mut Transaction::Admin(&mut txn), ns.id(), "test_view").unwrap();
	assert!(found.is_some());

	CatalogStore::drop_view(&mut txn, created.id()).unwrap();

	let found = CatalogStore::find_view_by_name(&mut Transaction::Admin(&mut txn), ns.id(), "test_view").unwrap();
	assert!(found.is_none());
}

#[test]
fn test_drop_nonexistent_view() {
	let mut txn = create_test_admin_transaction();

	let non_existent = ViewId(999999);
	let result = CatalogStore::drop_view(&mut txn, non_existent);
	assert!(result.is_ok());
}

#[test]
fn test_drop_view_cleans_up_metadata() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	let ns = create_namespace(&mut txn, "view_meta_ns");

	let view = create_view(
		&mut txn,
		"view_meta_ns",
		"meta_view",
		&[
			ViewColumnToCreate {
				name: Fragment::internal("col_a"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Int32),
				dictionary_id: None,
			},
			ViewColumnToCreate {
				name: Fragment::internal("col_b"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Utf8),
				dictionary_id: None,
			},
		],
	);

	let columns = CatalogStore::list_columns(&mut Transaction::Admin(&mut txn), view.id()).unwrap();
	assert_eq!(columns.len(), 2);

	CatalogStore::drop_view(&mut txn, view.id()).unwrap();

	let columns = CatalogStore::list_columns(&mut Transaction::Admin(&mut txn), view.id()).unwrap();
	assert!(columns.is_empty());

	let found = CatalogStore::find_view_by_name(&mut Transaction::Admin(&mut txn), ns.id(), "meta_view").unwrap();
	assert!(found.is_none());
}

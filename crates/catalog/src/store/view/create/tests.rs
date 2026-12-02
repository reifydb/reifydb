// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::id::object::{NamespaceId, ViewId},
	key::namespace::NamespaceViewKey,
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::multi::RangeScope;
use reifydb_value::fragment::Fragment;

use super::ViewStorage;
use crate::{
	CatalogStore,
	store::view::{create::ViewToCreate, shape::view_namespace},
	test_utils::ensure_test_namespace,
};

#[test]
fn test_create_deferred_view() {
	let mut txn = create_test_admin_transaction();

	let namespace = ensure_test_namespace(&mut txn);

	let to_create = ViewToCreate {
		namespace: namespace.id(),
		name: Fragment::internal("test_view"),
		columns: vec![],
		storage: ViewStorage::default(),
		sort: vec![],
	};

	let result = CatalogStore::create_deferred_view(&mut txn, to_create.clone()).unwrap();
	assert_eq!(result.id(), ViewId(16385));
	assert_eq!(result.namespace(), NamespaceId(16385));
	assert_eq!(result.name(), "test_view");

	let err = CatalogStore::create_deferred_view(&mut txn, to_create).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_003");
}

#[test]
fn test_view_linked_to_namespace() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let to_create = ViewToCreate {
		namespace: namespace.id(),
		name: Fragment::internal("test_view"),
		columns: vec![],
		storage: ViewStorage::default(),
		sort: vec![],
	};

	CatalogStore::create_deferred_view(&mut txn, to_create).unwrap();

	let to_create = ViewToCreate {
		namespace: namespace.id(),
		name: Fragment::internal("another_view"),
		columns: vec![],
		storage: ViewStorage::default(),
		sort: vec![],
	};

	CatalogStore::create_deferred_view(&mut txn, to_create).unwrap();

	let links: Vec<_> = txn
		.range(NamespaceViewKey::full_scan(namespace.id()), RangeScope::All, 1024)
		.unwrap()
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(links.len(), 2);

	let link = &links[1];
	let bytes = &link.bytes;
	assert_eq!(view_namespace::get_id(EncodedCatalogRow::view(bytes)), 16385);
	assert_eq!(view_namespace::get_name(EncodedCatalogRow::view(bytes)), "test_view");

	let link = &links[0];
	let bytes = &link.bytes;
	assert_eq!(view_namespace::get_id(EncodedCatalogRow::view(bytes)), 16386);
	assert_eq!(view_namespace::get_name(EncodedCatalogRow::view(bytes)), "another_view");
}

#[test]
fn test_create_deferred_view_missing_namespace() {
	let mut txn = create_test_admin_transaction();

	let to_create = ViewToCreate {
		namespace: NamespaceId(999),
		name: Fragment::internal("my_view"),
		columns: vec![],
		storage: ViewStorage::default(),
		sort: vec![],
	};

	CatalogStore::create_deferred_view(&mut txn, to_create).unwrap_err();
}

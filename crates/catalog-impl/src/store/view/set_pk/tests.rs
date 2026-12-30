// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::view::ViewStorage;
use reifydb_model::interface::catalog::id::{index::PrimaryKeyId, object::ViewId};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use crate::{
	CatalogStore,
	store::view::create::{ViewColumnToCreate, ViewToCreate},
	test_utils::ensure_test_namespace,
};

#[test]
fn test_set_view_primary_key() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let view = CatalogStore::create_deferred_view(
		&mut txn,
		ViewToCreate {
			name: Fragment::internal("test_view"),
			namespace: namespace.id(),
			columns: vec![ViewColumnToCreate {
				name: Fragment::internal("id"),
				fragment: Fragment::None,
				constraint: TypeConstraint::of(ValueType::Uint64),
				dictionary_id: None,
			}],
			storage: ViewStorage::default(),
			sort: vec![],
		},
	)
	.unwrap();

	CatalogStore::set_view_primary_key(&mut txn, view.id(), PrimaryKeyId(42)).unwrap();
}

#[test]
fn test_set_view_primary_key_nonexistent() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::set_view_primary_key(&mut txn, ViewId(999), PrimaryKeyId(1));

	assert!(result.is_err());
	let err = result.unwrap_err();
	assert!(err.to_string().contains("View with ID 999 not found"));
	assert!(err.to_string().contains("critical catalog inconsistency"));
}

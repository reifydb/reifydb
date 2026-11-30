// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::value_type::ValueType;

use crate::CatalogStore;

#[test]
fn test_find_identity_attribute_by_name() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_identity_attribute(&mut txn, "org_id", ValueType::Utf8).unwrap();
	let found = CatalogStore::find_identity_attribute_by_name(&mut Transaction::Admin(&mut txn), "org_id").unwrap();
	assert!(found.is_some());
	assert_eq!(found.unwrap().name, "org_id");
}

#[test]
fn test_find_identity_attribute_by_name_not_found() {
	let mut txn = create_test_admin_transaction();
	let found = CatalogStore::find_identity_attribute_by_name(&mut Transaction::Admin(&mut txn), "nonexistent")
		.unwrap();
	assert!(found.is_none());
}

#[test]
fn test_find_identity_attribute_by_id() {
	let mut txn = create_test_admin_transaction();
	let created = CatalogStore::create_identity_attribute(&mut txn, "org_id", ValueType::Utf8).unwrap();
	let found = CatalogStore::find_identity_attribute(&mut Transaction::Admin(&mut txn), created.id).unwrap();
	assert!(found.is_some());
	assert_eq!(found.unwrap().id, created.id);
}

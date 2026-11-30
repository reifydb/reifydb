// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::value_type::ValueType;

use crate::CatalogStore;

#[test]
fn test_create_identity_attribute() {
	let mut txn = create_test_admin_transaction();
	let attribute = CatalogStore::create_identity_attribute(&mut txn, "org_id", ValueType::Utf8).unwrap();
	assert_eq!(attribute.name, "org_id");
	assert_eq!(attribute.value_type, ValueType::Utf8);
}

#[test]
fn test_create_identity_attribute_duplicate() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_identity_attribute(&mut txn, "org_id", ValueType::Utf8).unwrap();
	let err = CatalogStore::create_identity_attribute(&mut txn, "org_id", ValueType::Utf8).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_090");
}

#[test]
fn test_create_identity_attribute_value_type_round_trip() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_identity_attribute(&mut txn, "org_id", ValueType::Utf8).unwrap();
	let found = CatalogStore::find_identity_attribute_by_name(&mut Transaction::Admin(&mut txn), "org_id")
		.unwrap()
		.unwrap();
	assert_eq!(found.value_type, ValueType::Utf8);
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;

use crate::CatalogStore;

#[test]
fn test_create_role() {
	let mut txn = create_test_admin_transaction();
	let role = CatalogStore::create_role(&mut txn, "admin").unwrap();
	assert_eq!(role.name, "admin");
}

#[test]
fn test_create_role_duplicate() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_role(&mut txn, "admin").unwrap();
	let err = CatalogStore::create_role(&mut txn, "admin").unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_041");
}

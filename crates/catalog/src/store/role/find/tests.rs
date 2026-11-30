// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use crate::CatalogStore;

#[test]
fn test_find_role_by_name() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_role(&mut txn, "admin").unwrap();
	let found = CatalogStore::find_role_by_name(&mut Transaction::Admin(&mut txn), "admin").unwrap();
	assert!(found.is_some());
	assert_eq!(found.unwrap().name, "admin");
}

#[test]
fn test_find_role_by_name_not_found() {
	let mut txn = create_test_admin_transaction();
	let found = CatalogStore::find_role_by_name(&mut Transaction::Admin(&mut txn), "nonexistent").unwrap();
	assert!(found.is_none());
}

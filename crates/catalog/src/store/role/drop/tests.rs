// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use crate::CatalogStore;

#[test]
fn test_drop_role() {
	let mut txn = create_test_admin_transaction();
	let role = CatalogStore::create_role(&mut txn, "admin").unwrap();
	CatalogStore::drop_role(&mut txn, role.id).unwrap();
	let found = CatalogStore::find_role_by_name(&mut Transaction::Admin(&mut txn), "admin").unwrap();
	assert!(found.is_none());
}

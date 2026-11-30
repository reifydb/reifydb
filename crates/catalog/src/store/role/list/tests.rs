// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use crate::CatalogStore;

#[test]
fn test_list_roles() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_role(&mut txn, "admin").unwrap();
	CatalogStore::create_role(&mut txn, "editor").unwrap();
	let roles = CatalogStore::list_all_roles(&mut Transaction::Admin(&mut txn)).unwrap();
	assert_eq!(roles.len(), 2);
}

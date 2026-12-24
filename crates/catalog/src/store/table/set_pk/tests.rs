// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::{index::PrimaryKeyId, object::TableId};
use reifydb_testing::engine::create_test_admin_transaction;

use crate::{CatalogStore, test_utils::ensure_test_table};

#[test]
fn test_set_table_primary_key() {
	let mut txn = create_test_admin_transaction();
	let table = ensure_test_table(&mut txn);

	CatalogStore::set_table_primary_key(&mut txn, table.id, PrimaryKeyId(42)).unwrap();
}

#[test]
fn test_set_table_primary_key_nonexistent() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::set_table_primary_key(&mut txn, TableId::persistent(999), PrimaryKeyId(1));

	assert!(result.is_err());
	let err = result.unwrap_err();
	assert!(err.to_string().contains("Table with ID 999 not found"));
	assert!(err.to_string().contains("critical catalog inconsistency"));
}

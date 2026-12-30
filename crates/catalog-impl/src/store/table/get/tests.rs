// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::object::{NamespaceId, TableId};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;

use crate::{
	CatalogStore,
	test_utils::{create_namespace, create_table, ensure_test_namespace},
};

#[test]
fn test_ok() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	create_table(&mut txn, "namespace_one", "table_one", &[]);
	create_table(&mut txn, "namespace_two", "table_two", &[]);
	create_table(&mut txn, "namespace_three", "table_three", &[]);

	let result = CatalogStore::get_table(&mut Transaction::Admin(&mut txn), TableId::persistent(16386)).unwrap();

	assert_eq!(result.id, TableId::persistent(16386));
	assert_eq!(result.namespace, NamespaceId(16387));
	assert_eq!(result.name, "table_two");
}

#[test]
fn test_not_found() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	create_table(&mut txn, "namespace_one", "table_one", &[]);
	create_table(&mut txn, "namespace_two", "table_two", &[]);
	create_table(&mut txn, "namespace_three", "table_three", &[]);

	let err = CatalogStore::get_table(&mut Transaction::Admin(&mut txn), TableId::persistent(42)).unwrap_err();

	assert_eq!(err.code, "INTERNAL_ERROR");
	assert!(err.message.contains("TableId { number: 42, durability: Persistent }"));
	assert!(err.message.contains("not found in catalog"));
}

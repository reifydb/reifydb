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

	let result =
		CatalogStore::find_table_by_name(&mut Transaction::Admin(&mut txn), NamespaceId(16387), "table_two")
			.unwrap()
			.unwrap();
	assert_eq!(result.id, TableId::persistent(16386));
	assert_eq!(result.namespace, NamespaceId(16387));
	assert_eq!(result.name, "table_two");
}

#[test]
fn test_empty() {
	let mut txn = create_test_admin_transaction();

	let result =
		CatalogStore::find_table_by_name(&mut Transaction::Admin(&mut txn), NamespaceId(16385), "some_table")
			.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_not_found_different_table() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	create_table(&mut txn, "namespace_one", "table_one", &[]);
	create_table(&mut txn, "namespace_two", "table_two", &[]);
	create_table(&mut txn, "namespace_three", "table_three", &[]);

	let result = CatalogStore::find_table_by_name(
		&mut Transaction::Admin(&mut txn),
		NamespaceId(16385),
		"table_four_two",
	)
	.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_not_found_different_namespace() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	create_table(&mut txn, "namespace_one", "table_one", &[]);
	create_table(&mut txn, "namespace_two", "table_two", &[]);
	create_table(&mut txn, "namespace_three", "table_three", &[]);

	let result =
		CatalogStore::find_table_by_name(&mut Transaction::Admin(&mut txn), NamespaceId::DEFAULT, "table_two")
			.unwrap();
	assert!(result.is_none());
}

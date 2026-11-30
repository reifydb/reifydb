// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use crate::{
	CatalogStore,
	test_utils::{create_namespace, create_source, ensure_test_namespace},
};

#[test]
fn test_find_source_by_name_ok() {
	let mut txn = create_test_admin_transaction();
	let _namespace_one = create_namespace(&mut txn, "namespace_one");
	let namespace_two = create_namespace(&mut txn, "namespace_two");

	create_source(&mut txn, "namespace_one", "source_one", "kafka");
	create_source(&mut txn, "namespace_two", "source_two", "postgres");

	let result =
		CatalogStore::find_source_by_name(&mut Transaction::Admin(&mut txn), namespace_two.id(), "source_two")
			.unwrap()
			.unwrap();
	assert_eq!(result.name, "source_two");
	assert_eq!(result.namespace, namespace_two.id());
	assert_eq!(result.connector, "postgres");
}

#[test]
fn test_find_source_by_name_empty() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let result = CatalogStore::find_source_by_name(
		&mut Transaction::Admin(&mut txn),
		test_namespace.id(),
		"some_source",
	)
	.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_find_source_by_name_not_found() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	create_source(&mut txn, "test_namespace", "source_one", "kafka");
	create_source(&mut txn, "test_namespace", "source_two", "postgres");

	let result = CatalogStore::find_source_by_name(
		&mut Transaction::Admin(&mut txn),
		test_namespace.id(),
		"source_three",
	)
	.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_find_source_by_name_different_namespace() {
	let mut txn = create_test_admin_transaction();
	let _namespace_one = create_namespace(&mut txn, "namespace_one");
	let namespace_two = create_namespace(&mut txn, "namespace_two");

	create_source(&mut txn, "namespace_one", "my_source", "kafka");

	let result =
		CatalogStore::find_source_by_name(&mut Transaction::Admin(&mut txn), namespace_two.id(), "my_source")
			.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_find_source_by_name_case_sensitive() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	create_source(&mut txn, "test_namespace", "MySource", "kafka");

	let result =
		CatalogStore::find_source_by_name(&mut Transaction::Admin(&mut txn), test_namespace.id(), "mysource")
			.unwrap();
	assert!(result.is_none());

	let result =
		CatalogStore::find_source_by_name(&mut Transaction::Admin(&mut txn), test_namespace.id(), "MySource")
			.unwrap();
	assert!(result.is_some());
}

#[test]
fn test_find_source_by_id() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);

	let source = create_source(&mut txn, "test_namespace", "test_source", "kafka");

	let result = CatalogStore::find_source(&mut Transaction::Admin(&mut txn), source.id).unwrap().unwrap();
	assert_eq!(result.id, source.id);
	assert_eq!(result.name, "test_source");
	assert_eq!(result.connector, "kafka");
}

#[test]
fn test_find_source_by_id_not_found() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::find_source(&mut Transaction::Admin(&mut txn), 999.into()).unwrap();
	assert!(result.is_none());
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use crate::{
	CatalogStore,
	test_utils::{create_namespace, create_sink, ensure_test_namespace},
};

#[test]
fn test_find_sink_by_name_ok() {
	let mut txn = create_test_admin_transaction();
	let _namespace_one = create_namespace(&mut txn, "namespace_one");
	let namespace_two = create_namespace(&mut txn, "namespace_two");

	create_sink(&mut txn, "namespace_one", "sink_one", "kafka");
	create_sink(&mut txn, "namespace_two", "sink_two", "postgres");

	let result = CatalogStore::find_sink_by_name(&mut Transaction::Admin(&mut txn), namespace_two.id(), "sink_two")
		.unwrap()
		.unwrap();
	assert_eq!(result.name, "sink_two");
	assert_eq!(result.namespace, namespace_two.id());
	assert_eq!(result.connector, "postgres");
}

#[test]
fn test_find_sink_by_name_empty() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let result =
		CatalogStore::find_sink_by_name(&mut Transaction::Admin(&mut txn), test_namespace.id(), "some_sink")
			.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_find_sink_by_name_not_found() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	create_sink(&mut txn, "test_namespace", "sink_one", "kafka");
	create_sink(&mut txn, "test_namespace", "sink_two", "postgres");

	let result =
		CatalogStore::find_sink_by_name(&mut Transaction::Admin(&mut txn), test_namespace.id(), "sink_three")
			.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_find_sink_by_name_different_namespace() {
	let mut txn = create_test_admin_transaction();
	let _namespace_one = create_namespace(&mut txn, "namespace_one");
	let namespace_two = create_namespace(&mut txn, "namespace_two");

	create_sink(&mut txn, "namespace_one", "my_sink", "kafka");

	let result = CatalogStore::find_sink_by_name(&mut Transaction::Admin(&mut txn), namespace_two.id(), "my_sink")
		.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_find_sink_by_name_case_sensitive() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	create_sink(&mut txn, "test_namespace", "MySink", "kafka");

	let result = CatalogStore::find_sink_by_name(&mut Transaction::Admin(&mut txn), test_namespace.id(), "mysink")
		.unwrap();
	assert!(result.is_none());

	let result = CatalogStore::find_sink_by_name(&mut Transaction::Admin(&mut txn), test_namespace.id(), "MySink")
		.unwrap();
	assert!(result.is_some());
}

#[test]
fn test_find_sink_by_id() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);

	let sink = create_sink(&mut txn, "test_namespace", "test_sink", "kafka");

	let result = CatalogStore::find_sink(&mut Transaction::Admin(&mut txn), sink.id).unwrap().unwrap();
	assert_eq!(result.id, sink.id);
	assert_eq!(result.name, "test_sink");
	assert_eq!(result.connector, "kafka");
}

#[test]
fn test_find_sink_by_id_not_found() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::find_sink(&mut Transaction::Admin(&mut txn), 999.into()).unwrap();
	assert!(result.is_none());
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use crate::{CatalogStore, store::namespace::NamespaceId, test_utils::create_namespace};

#[test]
fn test_ok() {
	let mut txn = create_test_admin_transaction();

	create_namespace(&mut txn, "test_namespace");

	let namespace = CatalogStore::find_namespace_by_name(&mut Transaction::Admin(&mut txn), "test_namespace")
		.unwrap()
		.unwrap();

	assert_eq!(namespace.id(), NamespaceId(16385));
	assert_eq!(namespace.name(), "test_namespace");
}

#[test]
fn test_empty() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::find_namespace_by_name(&mut Transaction::Admin(&mut txn), "test_namespace").unwrap();

	assert_eq!(result, None);
}

#[test]
fn test_not_found() {
	let mut txn = create_test_admin_transaction();

	create_namespace(&mut txn, "another_namespace");

	let result = CatalogStore::find_namespace_by_name(&mut Transaction::Admin(&mut txn), "test_namespace").unwrap();
	assert_eq!(result, None);
}

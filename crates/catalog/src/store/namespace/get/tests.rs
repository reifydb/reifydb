// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use crate::{CatalogStore, store::namespace::NamespaceId, test_utils::create_namespace};

#[test]
fn test_ok() {
	let mut txn = create_test_admin_transaction();

	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	let result = CatalogStore::get_namespace(&mut Transaction::Admin(&mut txn), NamespaceId(16386)).unwrap();

	assert_eq!(result.id(), NamespaceId(16386));
	assert_eq!(result.name(), "namespace_two");
}

#[test]
fn test_not_found() {
	let mut txn = create_test_admin_transaction();

	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");
	create_namespace(&mut txn, "namespace_three");

	let err = CatalogStore::get_namespace(&mut Transaction::Admin(&mut txn), NamespaceId(23)).unwrap_err();

	assert_eq!(err.code, "INTERNAL_ERROR");
	assert!(err.message.contains("NamespaceId(23)"));
	assert!(err.message.contains("not found in catalog"));
}

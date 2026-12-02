// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::id::object::NamespaceId;
use reifydb_test_harness::engine::create_test_admin_transaction;

use crate::{CatalogStore, store::namespace::create::NamespaceToCreate};

#[test]
fn test_create_namespace() {
	let mut txn = create_test_admin_transaction();

	let to_create = NamespaceToCreate {
		namespace_fragment: None,
		name: "test_namespace".to_string(),
		local_name: "test_namespace".to_string(),
		parent_id: NamespaceId(0),
		grpc: None,
		token: None,
	};

	let result = CatalogStore::create_namespace(&mut txn, to_create.clone()).unwrap();
	assert_eq!(result.id(), NamespaceId(16385));
	assert_eq!(result.name(), "test_namespace");

	let err = CatalogStore::create_namespace(&mut txn, to_create).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_001");
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::policy::{PolicyTargetType, PolicyToCreate};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;

use crate::CatalogStore;

#[test]
fn test_find_policy_by_name() {
	let mut txn = create_test_admin_transaction();
	let to_create = PolicyToCreate {
		name: Some("test_policy".to_string()),
		target_type: PolicyTargetType::Table,
		target_namespace: None,
		target_object: None,
		operations: vec![],
	};
	CatalogStore::create_policy(&mut txn, to_create).unwrap();
	let found = CatalogStore::find_policy_by_name(&mut Transaction::Admin(&mut txn), "test_policy").unwrap();
	assert!(found.is_some());
	assert_eq!(found.unwrap().name, Some("test_policy".to_string()));
}

#[test]
fn test_find_policy_by_name_not_found() {
	let mut txn = create_test_admin_transaction();
	let found = CatalogStore::find_policy_by_name(&mut Transaction::Admin(&mut txn), "nonexistent").unwrap();
	assert!(found.is_none());
}

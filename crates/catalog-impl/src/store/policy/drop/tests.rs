// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::policy::{PolicyTargetType, PolicyToCreate};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;

use crate::CatalogStore;

#[test]
fn test_drop_policy() {
	let mut txn = create_test_admin_transaction();
	let to_create = PolicyToCreate {
		name: Some("test_policy".to_string()),
		target_type: PolicyTargetType::Table,
		target_namespace: None,
		target_object: None,
		operations: vec![],
	};
	let (def, _) = CatalogStore::create_policy(&mut txn, to_create).unwrap();
	CatalogStore::drop_policy(&mut txn, def.id).unwrap();
	let found = CatalogStore::find_policy(&mut Transaction::Admin(&mut txn), def.id).unwrap();
	assert!(found.is_none());
}

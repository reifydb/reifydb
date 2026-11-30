// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::policy::{PolicyTargetType, PolicyToCreate};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use crate::CatalogStore;

#[test]
fn test_alter_policy_enabled() {
	let mut txn = create_test_admin_transaction();
	let to_create = PolicyToCreate {
		name: Some("test_policy".to_string()),
		target_type: PolicyTargetType::Table,
		target_namespace: None,
		target_object: None,
		operations: vec![],
	};
	let (def, _) = CatalogStore::create_policy(&mut txn, to_create).unwrap();
	assert!(def.enabled);

	CatalogStore::alter_policy_enabled(&mut txn, def.id, false).unwrap();
	let found = CatalogStore::find_policy(&mut Transaction::Admin(&mut txn), def.id).unwrap().unwrap();
	assert!(!found.enabled);

	CatalogStore::alter_policy_enabled(&mut txn, def.id, true).unwrap();
	let found = CatalogStore::find_policy(&mut Transaction::Admin(&mut txn), def.id).unwrap().unwrap();
	assert!(found.enabled);
}

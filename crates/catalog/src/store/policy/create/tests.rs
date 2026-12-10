// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::policy::{PolicyOpToCreate, PolicyTargetType, PolicyToCreate};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use crate::CatalogStore;

#[test]
fn test_create_policy() {
	let mut txn = create_test_admin_transaction();
	let to_create = PolicyToCreate {
		name: Some("insert_gate".to_string()),
		target_type: PolicyTargetType::Table,
		target_namespace: None,
		target_object: None,
		operations: vec![PolicyOpToCreate {
			operation: "insert".to_string(),
			body_source: "require { true }".to_string(),
		}],
	};
	let (def, ops) = CatalogStore::create_policy(&mut txn, to_create).unwrap();
	assert_eq!(def.name, Some("insert_gate".to_string()));
	assert_eq!(def.target_type, PolicyTargetType::Table);
	assert!(def.enabled);
	assert_eq!(ops.len(), 1);
	assert_eq!(ops[0].operation, "insert");
}

#[test]
fn test_create_policy_rejects_typo_on_crud_operation() {
	let mut txn = create_test_admin_transaction();
	let err = CatalogStore::create_policy(
		&mut txn,
		PolicyToCreate {
			name: Some("bad_table".to_string()),
			target_type: PolicyTargetType::Table,
			target_namespace: None,
			target_object: None,
			operations: vec![PolicyOpToCreate {
				operation: "select".to_string(),
				body_source: "filter { true }".to_string(),
			}],
		},
	)
	.unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_086");
}

#[test]
fn test_create_policy_rejects_unknown_session_operation() {
	let mut txn = create_test_admin_transaction();
	let err = CatalogStore::create_policy(
		&mut txn,
		PolicyToCreate {
			name: Some("bad_session".to_string()),
			target_type: PolicyTargetType::Session,
			target_namespace: None,
			target_object: None,
			operations: vec![PolicyOpToCreate {
				operation: "subscribe".to_string(),
				body_source: "filter { true }".to_string(),
			}],
		},
	)
	.unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_086");
}

#[test]
fn test_create_policy_rejects_op_on_operationless_target_type() {
	let mut txn = create_test_admin_transaction();
	let err = CatalogStore::create_policy(
		&mut txn,
		PolicyToCreate {
			name: Some("bad_sub".to_string()),
			target_type: PolicyTargetType::EphemeralSubscription,
			target_namespace: None,
			target_object: None,
			operations: vec![PolicyOpToCreate {
				operation: "from".to_string(),
				body_source: "filter { true }".to_string(),
			}],
		},
	)
	.unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_086");
}

#[test]
fn test_create_policy_accepts_from_on_view() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_policy(
		&mut txn,
		PolicyToCreate {
			name: Some("view_from".to_string()),
			target_type: PolicyTargetType::View,
			target_namespace: None,
			target_object: None,
			operations: vec![PolicyOpToCreate {
				operation: "from".to_string(),
				body_source: "filter { true }".to_string(),
			}],
		},
	)
	.unwrap();
}

#[test]
fn test_create_policy_allows_empty_operations() {
	let mut txn = create_test_admin_transaction();
	let (def, ops) = CatalogStore::create_policy(
		&mut txn,
		PolicyToCreate {
			name: Some("empty".to_string()),
			target_type: PolicyTargetType::Table,
			target_namespace: None,
			target_object: None,
			operations: vec![],
		},
	)
	.unwrap();
	assert!(def.enabled);
	assert!(ops.is_empty());
}

#[test]
fn test_create_policy_duplicate() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_policy(
		&mut txn,
		PolicyToCreate {
			name: Some("read_only".to_string()),
			target_type: PolicyTargetType::Table,
			target_namespace: None,
			target_object: None,
			operations: vec![],
		},
	)
	.unwrap();
	let err = CatalogStore::create_policy(
		&mut txn,
		PolicyToCreate {
			name: Some("read_only".to_string()),
			target_type: PolicyTargetType::Table,
			target_namespace: None,
			target_object: None,
			operations: vec![],
		},
	)
	.unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_042");
}

#[test]
fn test_create_durable_subscription_policy_with_connect() {
	let mut txn = create_test_admin_transaction();
	let (def, ops) = CatalogStore::create_policy(
		&mut txn,
		PolicyToCreate {
			name: Some("orders_connect".to_string()),
			target_type: PolicyTargetType::DurableSubscription,
			target_namespace: Some("app".to_string()),
			target_object: Some("orders".to_string()),
			operations: vec![PolicyOpToCreate {
				operation: "connect".to_string(),
				body_source: "filter { true }".to_string(),
			}],
		},
	)
	.unwrap();
	assert_eq!(def.target_type, PolicyTargetType::DurableSubscription);
	assert_eq!(ops.len(), 1);
	assert_eq!(ops[0].operation, "connect");

	let found = CatalogStore::find_policy_by_name(&mut Transaction::Admin(&mut txn), "orders_connect")
		.unwrap()
		.unwrap();
	assert_eq!(found.target_type, PolicyTargetType::DurableSubscription);
	assert_eq!(found.target_namespace.as_deref(), Some("app"));
	assert_eq!(found.target_object.as_deref(), Some("orders"));
}

#[test]
fn test_create_durable_subscription_policy_rejects_other_operations() {
	for operation in ["from", "call", "consume"] {
		let mut txn = create_test_admin_transaction();
		let err = CatalogStore::create_policy(
			&mut txn,
			PolicyToCreate {
				name: Some("bad_durable".to_string()),
				target_type: PolicyTargetType::DurableSubscription,
				target_namespace: None,
				target_object: None,
				operations: vec![PolicyOpToCreate {
					operation: operation.to_string(),
					body_source: "filter { true }".to_string(),
				}],
			},
		)
		.unwrap_err();
		let diagnostic = err.diagnostic();
		assert_eq!(diagnostic.code, "CA_086", "{operation}");
		assert_eq!(
			diagnostic.help.as_deref(),
			Some("valid operations for durable subscription policy: connect")
		);
	}
}

#[test]
fn test_create_queue_policy_reads_back_as_queue() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_policy(
		&mut txn,
		PolicyToCreate {
			name: Some("queue_pol".to_string()),
			target_type: PolicyTargetType::Queue,
			target_namespace: None,
			target_object: None,
			operations: vec![],
		},
	)
	.unwrap();
	let found = CatalogStore::find_policy_by_name(&mut Transaction::Admin(&mut txn), "queue_pol").unwrap().unwrap();
	assert_eq!(found.target_type, PolicyTargetType::Queue);
}

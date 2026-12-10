// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::policy::{PolicyId, PolicyOpToCreate, PolicyTargetType, PolicyToCreate};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};

use crate::CatalogStore;

#[test]
fn test_list_policies() {
	let mut txn = create_test_admin_transaction();
	let to_create = PolicyToCreate {
		name: Some("policy1".to_string()),
		target_type: PolicyTargetType::Table,
		target_namespace: None,
		target_object: None,
		operations: vec![],
	};
	CatalogStore::create_policy(&mut txn, to_create).unwrap();
	let policies = CatalogStore::list_all_policies(&mut Transaction::Admin(&mut txn)).unwrap();
	assert_eq!(policies.len(), 1);
}

#[test]
fn test_list_policy_operations() {
	let mut txn = create_test_admin_transaction();
	let to_create = PolicyToCreate {
		name: Some("policy1".to_string()),
		target_type: PolicyTargetType::Table,
		target_namespace: None,
		target_object: None,
		operations: vec![
			PolicyOpToCreate {
				operation: "from".to_string(),
				body_source: "filter { true }".to_string(),
			},
			PolicyOpToCreate {
				operation: "insert".to_string(),
				body_source: "require { false }".to_string(),
			},
		],
	};
	CatalogStore::create_policy(&mut txn, to_create).unwrap();
	let ops = CatalogStore::list_all_policy_operations(&mut Transaction::Admin(&mut txn)).unwrap();
	assert_eq!(ops.len(), 2);
}

fn create_scoped(
	txn: &mut AdminTransaction,
	name: &str,
	target_type: PolicyTargetType,
	namespace: Option<&str>,
	object: Option<&str>,
) -> PolicyId {
	let to_create = PolicyToCreate {
		name: Some(name.to_string()),
		target_type,
		target_namespace: namespace.map(str::to_string),
		target_object: object.map(str::to_string),
		operations: vec![],
	};
	CatalogStore::create_policy(txn, to_create).unwrap().0.id
}

#[test]
fn test_list_durable_subscription_policy_ids_matches_exact_target_only() {
	let mut txn = create_test_admin_transaction();
	let durable = PolicyTargetType::DurableSubscription;
	let first = create_scoped(&mut txn, "exact_1", durable, Some("app::events"), Some("orders"));
	create_scoped(&mut txn, "namespace_wide", durable, Some("app::events"), None);
	create_scoped(&mut txn, "global", durable, None, None);
	create_scoped(&mut txn, "other_name", durable, Some("app::events"), Some("orders_2"));
	create_scoped(&mut txn, "other_namespace", durable, Some("app"), Some("orders"));
	create_scoped(&mut txn, "longer_namespace", durable, Some("app::events::x"), Some("orders"));
	create_scoped(&mut txn, "table", PolicyTargetType::Table, Some("app::events"), Some("orders"));
	create_scoped(&mut txn, "view", PolicyTargetType::View, Some("app::events"), Some("orders"));
	create_scoped(&mut txn, "queue", PolicyTargetType::Queue, Some("app::events"), Some("orders"));
	create_scoped(
		&mut txn,
		"ephemeral",
		PolicyTargetType::EphemeralSubscription,
		Some("app::events"),
		Some("orders"),
	);
	let second = create_scoped(&mut txn, "exact_2", durable, Some("app::events"), Some("orders"));

	let mut ids = CatalogStore::list_durable_subscription_policy_ids(
		&mut Transaction::Admin(&mut txn),
		"app::events",
		"orders",
	)
	.unwrap();
	ids.sort();

	assert_eq!(ids, vec![first, second]);
}

#[test]
fn test_list_durable_subscription_policy_ids_empty_when_none_match() {
	let mut txn = create_test_admin_transaction();
	create_scoped(&mut txn, "namespace_wide", PolicyTargetType::DurableSubscription, Some("app"), None);
	create_scoped(&mut txn, "global", PolicyTargetType::DurableSubscription, None, None);

	let ids =
		CatalogStore::list_durable_subscription_policy_ids(&mut Transaction::Admin(&mut txn), "app", "orders")
			.unwrap();

	assert!(ids.is_empty());
}

#[test]
fn test_list_durable_subscription_policy_ids_ignores_empty_scope_texts() {
	let mut txn = create_test_admin_transaction();
	create_scoped(&mut txn, "global", PolicyTargetType::DurableSubscription, None, None);

	let ids =
		CatalogStore::list_durable_subscription_policy_ids(&mut Transaction::Admin(&mut txn), "", "").unwrap();

	assert!(ids.is_empty());
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::flow::operator::OperatorDef;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use crate::{
	CatalogStore,
	test_utils::{create_flow, create_namespace, create_operator, ensure_test_flow},
};

#[test]
fn test_list_operators_by_flow() {
	let mut txn = create_test_admin_transaction();
	let _namespace = create_namespace(&mut txn, "test_namespace");
	let flow = ensure_test_flow(&mut txn);

	let operator = create_operator(&mut txn, flow.id, OperatorDef::SourceInlineData {});

	let operators = CatalogStore::list_operators_by_flow(&mut Transaction::Admin(&mut txn), flow.id).unwrap();
	assert_eq!(operators.len(), 1);
	assert_eq!(operators[0].id, operator.id);
}

#[test]
fn test_list_operators_by_flow_empty() {
	let mut txn = create_test_admin_transaction();
	let _namespace = create_namespace(&mut txn, "test_namespace");
	let flow = ensure_test_flow(&mut txn);

	let operators = CatalogStore::list_operators_by_flow(&mut Transaction::Admin(&mut txn), flow.id).unwrap();
	assert!(operators.is_empty());
}

#[test]
fn test_list_operators_by_flow_multiple() {
	let mut txn = create_test_admin_transaction();
	let _namespace = create_namespace(&mut txn, "test_namespace");
	let flow = ensure_test_flow(&mut txn);

	let node1 = create_operator(&mut txn, flow.id, OperatorDef::SourceInlineData {});
	let node2 = create_operator(&mut txn, flow.id, OperatorDef::SourceInlineData {});
	let node3 = create_operator(&mut txn, flow.id, OperatorDef::SourceInlineData {});

	let operators = CatalogStore::list_operators_by_flow(&mut Transaction::Admin(&mut txn), flow.id).unwrap();
	assert_eq!(operators.len(), 3);

	let ids: Vec<_> = operators.iter().map(|n| n.id).collect();
	assert!(ids.contains(&node1.id));
	assert!(ids.contains(&node2.id));
	assert!(ids.contains(&node3.id));
}

#[test]
fn test_list_operators_all() {
	let mut txn = create_test_admin_transaction();
	let _namespace = create_namespace(&mut txn, "test_namespace");
	let flow = ensure_test_flow(&mut txn);

	create_operator(&mut txn, flow.id, OperatorDef::SourceInlineData {});
	create_operator(&mut txn, flow.id, OperatorDef::SourceInlineData {});

	let operators = CatalogStore::list_operators_all(&mut Transaction::Admin(&mut txn)).unwrap();
	assert_eq!(operators.len(), 2);
}

#[test]
fn test_list_operators_all_empty() {
	let mut txn = create_test_admin_transaction();

	let operators = CatalogStore::list_operators_all(&mut Transaction::Admin(&mut txn)).unwrap();
	assert!(operators.is_empty());
}

#[test]
fn test_list_operators_all_multiple_flows() {
	let mut txn = create_test_admin_transaction();
	let _namespace = create_namespace(&mut txn, "test_namespace");

	let flow1 = create_flow(&mut txn, "test_namespace", "flow_one");
	let flow2 = create_flow(&mut txn, "test_namespace", "flow_two");

	create_operator(&mut txn, flow1.id, OperatorDef::SourceInlineData {});
	create_operator(&mut txn, flow1.id, OperatorDef::SourceInlineData {});
	create_operator(&mut txn, flow2.id, OperatorDef::SourceInlineData {});

	let all_nodes = CatalogStore::list_operators_all(&mut Transaction::Admin(&mut txn)).unwrap();
	assert_eq!(all_nodes.len(), 3);

	let flow1_nodes: Vec<_> = all_nodes.iter().filter(|(flow, _)| *flow == flow1.id).collect();
	let flow2_nodes: Vec<_> = all_nodes.iter().filter(|(flow, _)| *flow == flow2.id).collect();

	assert_eq!(flow1_nodes.len(), 2);
	assert_eq!(flow2_nodes.len(), 1);
}

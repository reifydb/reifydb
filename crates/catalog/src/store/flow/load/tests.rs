// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::flow::operator::OperatorDef;
use reifydb_test_harness::engine::create_test_admin_transaction;

use super::*;
use crate::test_utils::{create_flow, create_namespace, create_operator};

#[test]
fn the_loader_restores_every_persisted_operator() {
	let mut txn = create_test_admin_transaction();
	create_namespace(&mut txn, "test");
	let flow = create_flow(&mut txn, "test", "win");
	let first = create_operator(&mut txn, flow.id, OperatorDef::SourceInlineData {});
	let second = create_operator(&mut txn, flow.id, OperatorDef::SourceInlineData {});

	let dag = CatalogStore::load_flow_dag(&mut Transaction::Admin(&mut txn), flow.id).unwrap();

	let mut restored: Vec<_> = dag.get_operator_ids().collect();
	restored.sort();
	let mut expected = vec![first.id, second.id];
	expected.sort();
	assert_eq!(restored, expected, "every persisted operator must come back");
	assert_eq!(dag.id, flow.id, "the loaded graph keeps the flow identity it was asked for");
}

#[test]
fn a_flow_with_no_operators_loads_as_an_empty_graph() {
	let mut txn = create_test_admin_transaction();
	create_namespace(&mut txn, "test");
	let flow = create_flow(&mut txn, "test", "empty");

	let dag = CatalogStore::load_flow_dag(&mut Transaction::Admin(&mut txn), flow.id).unwrap();

	assert_eq!(dag.get_operator_ids().count(), 0, "no operators persisted, so none restored");
	assert!(dag.topological_order().is_empty());
}

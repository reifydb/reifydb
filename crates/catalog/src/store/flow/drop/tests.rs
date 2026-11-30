// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{flow::operator::OperatorDef, interface::catalog::flow::FlowId};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use crate::{
	CatalogStore,
	test_utils::{create_flow, create_flow_edge, create_namespace, create_operator},
};

#[test]
fn test_drop_flow() {
	let mut txn = create_test_admin_transaction();
	let _namespace = create_namespace(&mut txn, "test_namespace");
	let flow = create_flow(&mut txn, "test_namespace", "drop_test_flow");

	let node1 = create_operator(&mut txn, flow.id, OperatorDef::SourceInlineData {});
	let node2 = create_operator(&mut txn, flow.id, OperatorDef::SourceInlineData {});
	let edge = create_flow_edge(&mut txn, flow.id, node1.id, node2.id);

	assert!(CatalogStore::find_flow(&mut Transaction::Admin(&mut txn), flow.id).unwrap().is_some());
	assert!(CatalogStore::find_operator(&mut Transaction::Admin(&mut txn), node1.id).unwrap().is_some());
	assert!(CatalogStore::find_operator(&mut Transaction::Admin(&mut txn), node2.id).unwrap().is_some());
	assert!(CatalogStore::find_flow_edge(&mut Transaction::Admin(&mut txn), edge.id).unwrap().is_some());

	CatalogStore::drop_flow(&mut txn, flow.id).unwrap();

	assert!(CatalogStore::find_flow(&mut Transaction::Admin(&mut txn), flow.id).unwrap().is_none());

	assert!(CatalogStore::find_operator(&mut Transaction::Admin(&mut txn), node1.id).unwrap().is_none());
	assert!(CatalogStore::find_operator(&mut Transaction::Admin(&mut txn), node2.id).unwrap().is_none());

	assert!(CatalogStore::find_flow_edge(&mut Transaction::Admin(&mut txn), edge.id).unwrap().is_none());
}

#[test]
fn test_drop_nonexistent_flow() {
	let mut txn = create_test_admin_transaction();

	CatalogStore::drop_flow(&mut txn, FlowId(999)).unwrap();
}

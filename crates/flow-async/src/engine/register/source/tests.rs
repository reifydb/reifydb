// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::commit::tracker::WriteTracker;
use reifydb_model::{
	flow::operator::{FlowNode, OperatorDef},
	interface::catalog::flow::FlowId,
};
use reifydb_runtime::context::{RuntimeContext, spawner::Spawner};
use reifydb_testing::engine::TestEngine;
use reifydb_value::value::identity::IdentityId;

use super::*;
use crate::{
	operator::{metrics::OperatorMetricsRegistry, provider::EmptyOperatorProvider},
	transaction::substrate::FlowSubstrate,
};

#[test]
fn a_view_source_registers_only_under_its_own_view_object_id() {
	let engine = TestEngine::new();
	engine.admin("CREATE NAMESPACE app");
	engine.admin("CREATE TABLE app::t { id: int32 }");
	engine.admin("CREATE DEFERRED VIEW app::v { id: int32 } AS { FROM app::t MAP { id } }");

	let mut inner = FlowEngineInner::new(
		engine.catalog(),
		engine.executor().routines.clone(),
		RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
		Arc::new(EmptyOperatorProvider),
		FlowSubstrate::with_dictionary(
			engine.inner().dictionary_allocators(),
			engine.inner().operator_state(),
			WriteTracker::detached(),
		),
		OperatorMetricsRegistry::new(),
	);

	let mut admin = engine.begin_admin(IdentityId::system()).unwrap();
	let mut txn = Transaction::Admin(&mut admin);
	let namespace = engine.catalog().find_namespace_by_name(&mut txn, "app").unwrap().unwrap();
	let view = engine.catalog().find_view_by_name(&mut txn, namespace.id(), "v").unwrap().unwrap();

	let operator = OperatorId(7);
	let mut builder = FlowDag::builder(FlowId(1));
	builder.add_node(FlowNode::new(
		operator,
		OperatorDef::SourceView {
			view: view.id(),
		},
	));
	let flow = builder.build();

	inner.add_source_view(&mut txn, &flow, operator, view.id()).unwrap();

	assert_eq!(
		inner.sources.keys().copied().collect::<Vec<_>>(),
		vec![ObjectId::view(view.id())],
		"a view source must occupy exactly one routing key"
	);
	assert_eq!(
		inner.sources[&ObjectId::view(view.id())],
		vec![(FlowId(1), operator)],
		"and that key must carry exactly one registration for the operator"
	);
}

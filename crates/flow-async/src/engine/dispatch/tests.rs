// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, RecordBatch};
use reifydb_core::{
	commit::tracker::WriteTracker,
	common::{ChangeVersion, CommitVersion},
	flow::operator::{FlowNode, OperatorDef},
	interface::{
		catalog::{
			flow::{FlowId, OperatorId},
			id::object::ViewId,
		},
		change::{Change, Diff},
		flow::OperatorCapability,
	},
};
use reifydb_runtime::context::{RuntimeContext, spawner::Spawner};
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{error::ValueError, value::datetime::DateTime};

use crate::{
	engine::FlowEngineInner,
	operator::{
		HostOperator, host::HostContext, metrics::OperatorMetricsRegistry, provider::EmptyOperatorProvider,
	},
	transaction::{substrate::FlowSubstrate, tests::FlowTxn},
};

const FLOW: FlowId = FlowId(1);
const OPERATOR: OperatorId = OperatorId(1);

struct NegativeZeroOperator(fn(RecordBatch) -> Diff);

impl HostOperator for NegativeZeroOperator {
	fn id(&self) -> OperatorId {
		OPERATOR
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		let column: ArrayRef = Arc::new(Float64Array::from(vec![-0.0f64]));
		let batch = RecordBatch::try_from_iter([("c", column)]).unwrap();
		Ok(Change::from_flow(OPERATOR, change.version, vec![(self.0)(batch)], change.changed_at))
	}
}

fn engine_inner(engine: &TestEngine) -> FlowEngineInner {
	FlowEngineInner::new(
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
	)
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "is not canonical")]
fn an_operator_output_holding_negative_zero_panics() {
	let engine = TestEngine::new();
	let mut inner = engine_inner(&engine);
	inner.insert_operator(FLOW, OPERATOR, Box::new(NegativeZeroOperator(Diff::insert)));
	let node = FlowNode::new(
		OPERATOR,
		OperatorDef::SourceView {
			view: ViewId(1),
		},
	);
	let input = Change::from_flow(
		OPERATOR,
		ChangeVersion::from(CommitVersion(1)),
		Vec::<Diff>::new(),
		DateTime::default(),
	);
	let mut txn = engine.flow_txn().deferred();
	let _ = inner.apply(&mut txn, FLOW, &node, input);
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "is not canonical")]
fn an_operator_removal_holding_negative_zero_panics() {
	let engine = TestEngine::new();
	let mut inner = engine_inner(&engine);
	inner.insert_operator(FLOW, OPERATOR, Box::new(NegativeZeroOperator(Diff::remove)));
	let node = FlowNode::new(
		OPERATOR,
		OperatorDef::SourceView {
			view: ViewId(1),
		},
	);
	let input = Change::from_flow(
		OPERATOR,
		ChangeVersion::from(CommitVersion(1)),
		Vec::<Diff>::new(),
		DateTime::default(),
	);
	let mut txn = engine.flow_txn().deferred();
	let _ = inner.apply(&mut txn, FLOW, &node, input);
}

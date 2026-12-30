// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	sync::{Arc, Mutex},
};

use reifydb_catalog_impl::testing_catalog;
use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_core::commit::tracker::WriteTracker;
use reifydb_flow_async::{
	engine::FlowEngineInner,
	operator::{
		HostOperator, OperatorOutput, host::HostContext, metrics::OperatorMetricsRegistry,
		provider::EmptyOperatorProvider,
	},
	timer::wheel::TimerWheel,
	transaction::{FlowTransaction, source_watermark::SourceWatermarks, substrate::FlowSubstrate},
};
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	common::{CommitVersion, TimeDomain},
	flow::{
		dag::FlowDag,
		operator::{FlowNode, OperatorDef},
	},
	interface::{
		catalog::{
			flow::{FlowId, OperatorId},
			id::object::TableId,
		},
		change::Change,
		flow::OperatorCapability,
	},
	state::timer::TimerKind,
};
use reifydb_runtime::context::{RuntimeContext, spawner::Spawner, transaction::TransactionContext};
use reifydb_sub_subscription_ephemeral::transaction::EphemeralTransaction;
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	factory::time::at_millis,
	value::{datetime::DateTime, identity::IdentityId},
};

const FLOW: FlowId = FlowId(1);
const OPERATOR: OperatorId = OperatorId(1);

type Fired = Arc<Mutex<Vec<DateTime>>>;

struct Recording {
	fired: Fired,
}

impl HostOperator for Recording {
	fn id(&self) -> OperatorId {
		OPERATOR
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(change.into())
	}

	fn on_timer(
		&mut self,
		_host: &mut dyn HostContext,
		timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		self.fired.lock().unwrap().push(timer.due);
		Ok(None)
	}
}

fn ephemeral(engine: &TestEngine, state: HashMap<EncodedKey, EncodedBytes>) -> EphemeralTransaction {
	EphemeralTransaction::new(
		Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0))),
		CommitVersion(1),
		engine.multi().begin_query(engine.multi().generate_transaction_id()).unwrap(),
		testing_catalog(),
		state,
		engine.clock().clone(),
		FlowSubstrate::with_dictionary(
			engine.dictionary_allocators(),
			engine.operator_state(),
			WriteTracker::detached(),
		),
	)
}

fn engine_inner(engine: &TestEngine, fired: Fired) -> FlowEngineInner {
	let mut inner = FlowEngineInner::new(
		engine.catalog(),
		engine.executor().routines.clone(),
		RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
		Arc::new(EmptyOperatorProvider),
		FlowSubstrate::with_dictionary(
			engine.dictionary_allocators(),
			engine.operator_state(),
			WriteTracker::detached(),
		),
		OperatorMetricsRegistry::new(),
	);
	let mut builder = FlowDag::builder(FLOW);
	builder.add_node(FlowNode::new(
		OPERATOR,
		OperatorDef::SourceTable {
			table: TableId::persistent(1),
			time_domain: TimeDomain::Event,
		},
	));
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), builder.build()).unwrap();
	inner.insert_operator(
		FLOW,
		OPERATOR,
		Box::new(Recording {
			fired,
		}),
	);
	inner
}

#[test]
fn a_timer_armed_in_one_ephemeral_tick_fires_in_a_later_tick_from_the_carried_wheel_copy() {
	// Ephemeral wheels never reach the shared store, so dispatch must find them through the carried copies.
	let engine = TestEngine::new();
	let fired: Fired = Arc::default();
	let mut inner = engine_inner(&engine, fired.clone());

	let mut arming = ephemeral(&engine, HashMap::new());
	SourceWatermarks::advance(OPERATOR, &mut arming, at_millis(10_000)).unwrap();
	TimerWheel::arm(
		OPERATOR,
		&mut arming,
		&Timer {
			due: at_millis(20_000),
			kind: TimerKind::Seal,
			key: EncodedKey::new(b"bucket"),
		},
	)
	.unwrap();
	inner.process_tick(&mut arming, FLOW, CommitVersion(1)).unwrap();
	assert!(fired.lock().unwrap().is_empty(), "precondition: the timer is not due in the arming tick");
	arming.merge_state();
	let carried = arming.take_operator_queues();
	let state = arming.take_state();

	let mut later = ephemeral(&engine, state);
	later.operator_queues = carried;
	assert!(!later.operator_queue_has_wheel(OPERATOR), "precondition: the shared store holds no ephemeral wheel");
	SourceWatermarks::advance(OPERATOR, &mut later, at_millis(30_000)).unwrap();
	inner.process_tick(&mut later, FLOW, CommitVersion(1)).unwrap();

	assert_eq!(fired.lock().unwrap().clone(), vec![at_millis(20_000)]);
}

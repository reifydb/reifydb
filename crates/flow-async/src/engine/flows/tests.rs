// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{operator::state::OperatorState, pod::EncodedPodRow, shape::RowFamily};
use reifydb_core::{commit::tracker::WriteTracker, interface::store::WalkStep};
use reifydb_flow::operator::source::SourceOperator;
use reifydb_model::{
	common::{TimeDomain, WindowKind, WindowSize},
	flow::operator::{FlowNode, OperatorDef},
	interface::catalog::id::{buffer::SeriesId, object::ViewId},
	key::{
		operator::{
			keyspace::join::{JoinForgetDueKey, JoinRowForgetState as JoinRowForget},
			state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, range::unmanaged_key},
		},
		typed::direction::{Asc, Desc},
	},
	operator_with::{ApplyWith, MemberWith, Windows},
	state::{timer::StateStore, typed::SuffixBytes},
};
use reifydb_runtime::context::{RuntimeContext, spawner::Spawner};
use reifydb_store_operator::{api::StateRead, store::OperatorStore, types::OperatorWrite};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	util::hash::Hash128,
	value::{datetime::DateTime, duration::Duration, identity::IdentityId, row_number::RowNumber},
};

use super::*;
use crate::{
	operator::{
		host::{HostContext, TxnHostContext},
		metrics::OperatorMetricsRegistry,
		provider::EmptyOperatorProvider,
	},
	transaction::{
		FlowTransaction,
		join_forget::join_forget_key,
		substrate::{
			FlowSubstrate,
			tests::{next_lsn, persist},
		},
		tests::FlowTxn,
	},
};

fn held(store: &OperatorStore, operator: OperatorId) -> Vec<(GroupStateKey, EncodedPodRow)> {
	store.walk(OperatorStateKey::node_range(operator), WalkStep::of(64)).map(Result::unwrap).collect()
}

fn occupied_keyspaces(store: &OperatorStore, operator: OperatorId) -> Vec<KeyspaceId> {
	let mut keyspaces: Vec<KeyspaceId> =
		held(store, operator).iter().map(|(key, _)| key.keyspace().unwrap()).collect();
	keyspaces.sort_by_key(|keyspace| keyspace.0);
	keyspaces.dedup();
	keyspaces
}

#[test]
fn a_repeated_source_registration_leaves_one_entry() {
	let engine = TestEngine::new();
	let mut inner = FlowEngineInner::new(
		engine.catalog(),
		engine.executor().routines.clone(),
		RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
		Arc::new(EmptyOperatorProvider),
		FlowSubstrate::new(engine.inner().dictionary_allocators(), WriteTracker::detached()),
		OperatorMetricsRegistry::new(),
	);

	let object = ObjectId::View(ViewId(9));
	inner.add_source(FlowId(1), OperatorId(7), object);
	inner.add_source(FlowId(1), OperatorId(7), object);

	assert_eq!(inner.sources[&object], vec![(FlowId(1), OperatorId(7))]);
}

#[test]
fn removing_a_flow_drops_its_operators_state() {
	let engine = TestEngine::new();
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

	let operator = OperatorId(7);
	let mut builder = FlowDag::builder(FlowId(1));
	builder.add_node(FlowNode::new(
		operator,
		OperatorDef::SourceSeries {
			series: SeriesId::persistent(1),
			time_domain: TimeDomain::Processing,
		},
	));
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), builder.build()).unwrap();
	inner.insert_operator(
		FlowId(1),
		operator,
		Box::new(SourceOperator::from_columns(operator, &[], RowFamily::Table).unwrap()),
	);

	let store = inner.substrate.operators.clone().expect("the test substrate carries an operator store");
	store.apply_batch_with_checkpoints(
		&[OperatorWrite::Insert {
			operator,
			key: unmanaged_key(b"k").expect("a fixture name must fit the keyspace's id width").into(),
			post: EncodedPodRow::new(&[1u8; 64]),
		}],
		&[],
		&[],
		&[],
		Some(next_lsn()),
	)
	.unwrap();
	assert!(!held(&store, operator).is_empty(), "precondition: the operator's state is resident");

	inner.remove_flow(FlowId(1));

	assert_eq!(held(&store, operator), Vec::new(), "the retired operator's state must be dropped");
	assert!(
		store.stored_operators().unwrap().into_iter().all(|left| held(&store, left).is_empty()),
		"and no other operator may be left holding its rows"
	);
}

#[test]
fn removing_a_flow_drops_both_keyspaces_its_join_forget_entries_occupy() {
	let engine = TestEngine::new();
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

	let operator = OperatorId(7);
	let mut builder = FlowDag::builder(FlowId(1));
	builder.add_node(FlowNode::new(
		operator,
		OperatorDef::SourceSeries {
			series: SeriesId::persistent(1),
			time_domain: TimeDomain::Processing,
		},
	));
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), builder.build()).unwrap();
	inner.insert_operator(
		FlowId(1),
		operator,
		Box::new(SourceOperator::from_columns(operator, &[], RowFamily::Table).unwrap()),
	);

	let store = inner.substrate.operators.clone().expect("the test substrate carries an operator store");
	let at = DateTime::from_millis(5_000);
	store.apply_batch_with_checkpoints(
		&[
			OperatorWrite::Insert {
				operator,
				key: join_forget_key(GroupId::hashed(Hash128(3)), 0, RowNumber(1)),
				post: JoinRowForget {
					at,
				}
				.encode_state()
				.expect("a join forget payload must encode"),
			},
			OperatorWrite::Insert {
				operator,
				key: GroupStateKey::root(
					KeyspaceId::OPERATOR_QUEUE_JOIN_FORGET_DUE,
					JoinForgetDueKey {
						at: Asc(at),
						group: Desc(GroupId::hashed(Hash128(3))),
						side: Asc(0),
						row: Asc(RowNumber(1)),
					}
					.to_suffix_bytes(),
				),
				post: EncodedPodRow::new(&[]),
			},
		],
		&[],
		&[],
		&[],
		Some(next_lsn()),
	)
	.unwrap();
	assert_eq!(
		occupied_keyspaces(&store, operator),
		vec![KeyspaceId::JOIN_ROW_FORGET],
		"precondition: an arm occupies a group scoped state keyspace"
	);
	assert_eq!(
		store.operator_queue_snapshot(operator, KeyspaceId::OPERATOR_QUEUE_JOIN_FORGET_DUE).entries(),
		1,
		"precondition: and one entry in the join forget due queue"
	);

	inner.remove_flow(FlowId(1));

	assert_eq!(
		occupied_keyspaces(&store, operator),
		Vec::new(),
		"the retired operator must be left holding neither keyspace"
	);
	assert!(
		store.operator_queue_snapshot(operator, KeyspaceId::OPERATOR_QUEUE_JOIN_FORGET_DUE).is_empty(),
		"nor any entry in its join forget due queue"
	);
	assert_eq!(held(&store, operator), Vec::new(), "the retired operator's join forget entries must be dropped");
	assert!(
		store.stored_operators().unwrap().into_iter().all(|left| held(&store, left).is_empty()),
		"and no other operator may be left holding its rows"
	);
}

#[test]
fn removing_one_flow_spares_another_flows_operator_of_the_same_id() {
	let engine = TestEngine::new();
	let mut inner = FlowEngineInner::new(
		engine.catalog(),
		engine.executor().routines.clone(),
		RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
		Arc::new(EmptyOperatorProvider),
		FlowSubstrate::new(engine.inner().dictionary_allocators(), WriteTracker::detached()),
		OperatorMetricsRegistry::new(),
	);

	let operator = OperatorId(1);
	for flow_id in [FlowId(1), FlowId(2)] {
		let mut builder = FlowDag::builder(flow_id);
		builder.ephemeral();
		builder.add_node(FlowNode::new(
			operator,
			OperatorDef::SourceSeries {
				series: SeriesId::persistent(1),
				time_domain: TimeDomain::Processing,
			},
		));
		let mut registering = engine.begin_query(IdentityId::system()).unwrap();
		inner.register_flow_dag(&mut Transaction::Query(&mut registering), builder.build()).unwrap();
		inner.insert_operator(
			flow_id,
			operator,
			Box::new(SourceOperator::from_columns(operator, &[], RowFamily::Table).unwrap()),
		);
	}

	inner.remove_flow(FlowId(1));

	assert!(inner.operator(FlowId(1), operator).is_none(), "the retired flow's operator must be gone");
	assert!(
		inner.operator(FlowId(2), operator).is_some(),
		"the surviving flow's operator shares only the id, so it must still be registered"
	);
}

#[test]
fn removing_an_ephemeral_flow_leaves_the_shared_operator_state_untouched() {
	let engine = TestEngine::new();
	let store = engine.inner().operator_state();

	let operator = OperatorId(1);
	store.apply_batch_with_checkpoints(
		&[OperatorWrite::Insert {
			operator,
			key: unmanaged_key(b"k").expect("a fixture name must fit the keyspace's id width").into(),
			post: EncodedPodRow::new(&[1u8; 64]),
		}],
		&[],
		&[],
		&[],
		Some(next_lsn()),
	)
	.unwrap();
	let durable = held(&store, operator);
	assert!(!durable.is_empty(), "precondition: the durable operator's state is resident");

	let mut inner = FlowEngineInner::new(
		engine.catalog(),
		engine.executor().routines.clone(),
		RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
		Arc::new(EmptyOperatorProvider),
		FlowSubstrate::new(engine.inner().dictionary_allocators(), WriteTracker::detached()),
		OperatorMetricsRegistry::new(),
	);

	let mut builder = FlowDag::builder(FlowId(1));
	builder.ephemeral();
	builder.add_node(FlowNode::new(
		operator,
		OperatorDef::SourceSeries {
			series: SeriesId::persistent(1),
			time_domain: TimeDomain::Processing,
		},
	));
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), builder.build()).unwrap();
	inner.insert_operator(
		FlowId(1),
		operator,
		Box::new(SourceOperator::from_columns(operator, &[], RowFamily::Table).unwrap()),
	);

	inner.remove_flow(FlowId(1));

	assert_eq!(
		held(&store, operator),
		durable,
		"the durable operator's state must survive an unrelated flow retiring under its id"
	);
}

#[test]
fn removing_a_flow_drops_the_state_under_every_member_state_id() {
	// Fails when only node ids are dropped, which leaves every member's window state behind for good.
	let engine = TestEngine::new();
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

	let node = OperatorId(7);
	let states = [OperatorId(70), OperatorId(71)];
	let mut builder = FlowDag::builder(FlowId(1));
	builder.add_node(FlowNode::new(
		node,
		OperatorDef::Apply {
			operator: "split".to_string(),
			params: vec![],
			with: ApplyWith {
				windows: Windows::Members(
					states.iter()
						.map(|state| MemberWith {
							state: *state,
							window: WindowKind::Tumbling {
								size: WindowSize::Duration(
									Duration::from_milliseconds_const(1_000),
								),
							},
							immutable: None,
						})
						.collect(),
				),
				..ApplyWith::default()
			},
		},
	));
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), builder.build()).unwrap();

	let store = inner.substrate.operators.clone().expect("the test substrate carries an operator store");
	let key = GroupStateKey::from(unmanaged_key(b"k").expect("a fixture name must fit the keyspace's id width"));
	let mut txn = engine.flow_txn().deferred();
	let mut host = TxnHostContext::new(&mut txn, node).with_member_states(states.to_vec());
	for target in [node, states[0], states[1]] {
		host.state_target(target).expect("the node and its members are allowed state targets");
		host.state_set(vec![(key.clone(), EncodedPodRow::new(&[1u8; 64]))]).unwrap();
	}
	persist(&store, &txn.take_pending());
	for target in [node, states[0], states[1]] {
		assert!(!held(&store, target).is_empty(), "precondition: state is resident under {target}");
	}

	inner.remove_flow(FlowId(1));

	for target in [node, states[0], states[1]] {
		assert_eq!(held(&store, target), Vec::new(), "no key may be left under {target}");
	}
	assert!(
		store.stored_operators().unwrap().into_iter().all(|left| held(&store, left).is_empty()),
		"and no other id may be left holding rows"
	);
}

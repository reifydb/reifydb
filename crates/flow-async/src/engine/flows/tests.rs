// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::row::{operator::state::OperatorState, pod::EncodedPodRow, shape::RowFamily};
use reifydb_core::{
	commit::tracker::WriteTracker,
	common::TimeDomain,
	flow::operator::{FlowNode, OperatorDef},
	interface::catalog::id::{buffer::SeriesId, object::ViewId},
	key::operator::{
		keyspace::join::{JoinRowForgetState as JoinRowForget, join_forget_due_key},
		state::{KeyspaceId, group::GroupId, range::unmanaged_key},
	},
};
use reifydb_flow::operator::source::SourceOperator;
use reifydb_runtime::context::{RuntimeContext, spawner::Spawner};
use reifydb_store_operator::{store::OperatorStore, types::OperatorWrite};
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{
	byte_size::ByteSize,
	util::hash::Hash128,
	value::{datetime::DateTime, row_number::RowNumber},
};

use super::*;
use crate::{
	operator::{metrics::OperatorMetricsRegistry, provider::EmptyOperatorProvider},
	transaction::{
		join_forget::join_forget_key,
		substrate::{FlowSubstrate, tests::next_lsn},
	},
};

fn occupied_keyspaces(store: &OperatorStore, operator: OperatorId) -> Vec<KeyspaceId> {
	let mut keyspaces: Vec<KeyspaceId> = store
		.census()
		.unwrap()
		.into_iter()
		.filter(|entry| entry.operator == operator && entry.keys > 0)
		.map(|entry| entry.keyspace)
		.collect();
	keyspaces.sort_by_key(|keyspace| keyspace.0);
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
			series: SeriesId(1),
			time_domain: TimeDomain::None,
		},
	));
	inner.register_flow_dag(builder.build());
	inner.insert_operator(
		FlowId(1),
		operator,
		Box::new(SourceOperator::from_columns(operator, &[], HashMap::new(), RowFamily::Table).unwrap()),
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
		Some(next_lsn()),
	)
	.unwrap();
	assert!(store.bytes(operator).unwrap() > ByteSize::ZERO, "precondition: the operator's state is resident");

	inner.remove_flow(FlowId(1));

	assert_eq!(store.bytes(operator).unwrap(), ByteSize::ZERO, "the retired operator's state must be dropped");
	assert_eq!(
		store.total_bytes().unwrap(),
		ByteSize::ZERO,
		"and its bytes must leave the process-wide accounting"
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
			series: SeriesId(1),
			time_domain: TimeDomain::None,
		},
	));
	inner.register_flow_dag(builder.build());
	inner.insert_operator(
		FlowId(1),
		operator,
		Box::new(SourceOperator::from_columns(operator, &[], HashMap::new(), RowFamily::Table).unwrap()),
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
				key: join_forget_due_key(at, GroupId::hashed(Hash128(3)), 0, RowNumber(1)),
				post: EncodedPodRow::new(&[]),
			},
		],
		&[],
		&[],
		Some(next_lsn()),
	)
	.unwrap();
	assert_eq!(
		occupied_keyspaces(&store, operator),
		vec![KeyspaceId::JOIN_ROW_FORGET, KeyspaceId::JOIN_FORGET_DUE],
		"precondition: an arm occupies a group scoped keyspace and a root scoped one"
	);

	inner.remove_flow(FlowId(1));

	assert_eq!(
		occupied_keyspaces(&store, operator),
		Vec::new(),
		"the retired operator must be left holding neither keyspace"
	);
	assert_eq!(
		store.bytes(operator).unwrap(),
		ByteSize::ZERO,
		"the retired operator's join forget entries must be dropped"
	);
	assert_eq!(
		store.total_bytes().unwrap(),
		ByteSize::ZERO,
		"and their bytes must leave the process-wide accounting"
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
				series: SeriesId(1),
				time_domain: TimeDomain::None,
			},
		));
		inner.register_flow_dag(builder.build());
		inner.insert_operator(
			flow_id,
			operator,
			Box::new(
				SourceOperator::from_columns(operator, &[], HashMap::new(), RowFamily::Table).unwrap(),
			),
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
		Some(next_lsn()),
	)
	.unwrap();
	let durable_bytes = store.bytes(operator).unwrap();
	assert!(durable_bytes > ByteSize::ZERO, "precondition: the durable operator's state is resident");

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
			series: SeriesId(1),
			time_domain: TimeDomain::None,
		},
	));
	inner.register_flow_dag(builder.build());
	inner.insert_operator(
		FlowId(1),
		operator,
		Box::new(SourceOperator::from_columns(operator, &[], HashMap::new(), RowFamily::Table).unwrap()),
	);

	inner.remove_flow(FlowId(1));

	assert_eq!(
		store.bytes(operator).unwrap(),
		durable_bytes,
		"the durable operator's state must survive an unrelated flow retiring under its id"
	);
}

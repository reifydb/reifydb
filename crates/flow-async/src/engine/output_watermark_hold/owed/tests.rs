// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, sync::Arc};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_flow::context::FlowContext;
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	common::{CommitVersion, TimeDomain, WindowKind, WindowSize},
	flow::{
		dag::FlowDag,
		operator::{FlowNode, OperatorDef},
	},
	interface::catalog::{
		flow::{FlowEdge, FlowId},
		id::buffer::SeriesId,
	},
	operator_with::MemberWith,
	state::timer::{TimerKind, member_timer_key},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::RuntimeContext;
use reifydb_testing::engine::TestEngine;
use reifydb_value::{factory::time::at_millis, value::duration::Duration};

use super::*;
use crate::{
	engine::output_watermark_hold::output_watermarks,
	operator::{
		BoxedHostOperator,
		window::{
			member::MemberWindowConfig,
			operator::{WindowConfig, WindowOperator},
		},
	},
	timer::extension::TimerExtension,
	transaction::{source_watermark::SourceWatermarks, tests::FlowTxn},
};

const FLOW: FlowId = FlowId(1);

const SOURCE: OperatorId = OperatorId(1);

const NODE: OperatorId = OperatorId(2);

const SIZES_MS: [i64; 3] = [10_000, 60_000, 3_600_000];

const WATERMARK_MS: i64 = 7_200_000;

const DUE_MS: i64 = 1_000_000;

fn span(millis: i64) -> Duration {
	Duration::from_milliseconds_const(millis)
}

fn tumbling(size_ms: i64) -> WindowKind {
	WindowKind::Tumbling {
		size: WindowSize::Duration(span(size_ms)),
	}
}

fn member_node() -> BoxedHostOperator {
	let members = SIZES_MS
		.into_iter()
		.zip(10u64..)
		.map(|(size, state)| MemberWith {
			state: OperatorId(state),
			window: tumbling(size),
			immutable: None,
		})
		.collect();
	Box::new(
		WindowOperator::merged(MemberWindowConfig {
			parent_layout: None,
			operator: NODE,
			members,
			group_by: Vec::new(),
			aggregations: Vec::new(),
			runtime_context: RuntimeContext::testing(0, 1),
			routines: Routines::empty(),
			drop: Some(span(30_000)),
			ctx: Arc::new(FlowContext::default()),
		})
		.expect("the member window must build"),
	)
}

fn single_node(size_ms: i64) -> BoxedHostOperator {
	Box::new(
		WindowOperator::new(WindowConfig {
			parent_layout: None,
			operator: NODE,
			kind: tumbling(size_ms),
			group_by: Vec::new(),
			aggregations: Vec::new(),
			runtime_context: RuntimeContext::testing(0, 1),
			routines: Routines::empty(),
			drop: Some(span(30_000)),
			immutable: None,
			ctx: Arc::new(FlowContext::default()),
		})
		.expect("the single window must build"),
	)
}

fn stage(id: OperatorId) -> FlowNode {
	FlowNode::new(
		id,
		OperatorDef::Map {
			expressions: Vec::new(),
		},
	)
}

fn held_children(node: BoxedHostOperator, children: &[OperatorId], owed_key: Option<EncodedKey>) -> Vec<DateTime> {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().at(CommitVersion(1)).deferred();
	let mut builder = FlowDag::builder(FLOW);
	builder.add_node(FlowNode::new(
		SOURCE,
		OperatorDef::SourceSeries {
			series: SeriesId::persistent(SOURCE.0),
			time_domain: TimeDomain::Event,
		},
	));
	builder.add_node(stage(NODE));
	builder.add_edge(FlowEdge::new(1, FLOW, SOURCE, NODE)).expect("the edge joins two nodes");
	for (edge, child) in (2u64..).zip(children) {
		builder.add_node(stage(*child));
		builder.add_edge(FlowEdge::new(edge, FLOW, NODE, *child)).expect("the edge joins two nodes");
	}
	let flow = builder.build();
	SourceWatermarks::advance(SOURCE, &mut txn, at_millis(WATERMARK_MS)).expect("the source advances");
	if let Some(key) = owed_key {
		let timer = Timer {
			due: at_millis(DUE_MS),
			kind: TimerKind::Seal,
			key,
		};
		txn.arm_timer(NODE, &timer).expect("the timer arms");
	}
	let operators: BTreeMap<(FlowId, OperatorId), BoxedHostOperator> = BTreeMap::from([((FLOW, NODE), node)]);
	let owed = OwedTimers {
		flow_watermark: Some(at_millis(WATERMARK_MS)),
	};
	let computed = output_watermarks(
		&mut txn,
		&flow,
		&operators,
		flow.topological_order(),
		&[],
		&[(SOURCE, TimeDomain::Event)],
		&owed,
	)
	.expect("the output watermarks compute");
	children.iter().map(|child| computed[child]).collect()
}

#[test]
fn an_owed_timer_of_one_member_caps_that_members_child_only() {
	// Fails when every child is capped by the node's earliest timer: one member's backlog stalls the other views.
	let children = [OperatorId(3), OperatorId(4), OperatorId(5)];
	let empty = EncodedKey::new(Vec::new());

	let held = held_children(member_node(), &children, Some(member_timer_key(2, &empty)));

	let free: Vec<DateTime> =
		SIZES_MS.iter().map(|size| held_children(single_node(*size), &children[..1], None)[0]).collect();
	let capped = held_children(single_node(SIZES_MS[2]), &children[..1], Some(empty))[0];
	assert_eq!(held[..2], free[..2], "children 0 and 1 hold what single windows without an owed timer hold");
	assert_eq!(held[2], capped, "child 2 holds what a single window owing the same timer holds");
	assert!(capped < free[2], "precondition: the owed timer does cap the single window");
}

#[test]
fn an_input_whose_time_domain_was_never_resolved_is_an_internal_error() {
	// A missing domain is a registration bug; guessing one would merge a processing source as event time.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().at(CommitVersion(1)).deferred();
	let mut builder = FlowDag::builder(FLOW);
	builder.add_node(FlowNode::new(
		SOURCE,
		OperatorDef::SourceSeries {
			series: SeriesId::persistent(SOURCE.0),
			time_domain: TimeDomain::Event,
		},
	));
	builder.add_node(stage(NODE));
	builder.add_edge(FlowEdge::new(1, FLOW, SOURCE, NODE)).expect("the edge joins two nodes");
	let flow = builder.build();
	SourceWatermarks::advance(SOURCE, &mut txn, at_millis(WATERMARK_MS)).expect("the source advances");
	let operators: BTreeMap<(FlowId, OperatorId), BoxedHostOperator> = BTreeMap::new();
	let owed = OwedTimers {
		flow_watermark: Some(at_millis(WATERMARK_MS)),
	};

	let err = output_watermarks(&mut txn, &flow, &operators, flow.topological_order(), &[], &[], &owed)
		.expect_err("an unresolved input domain must be refused");

	assert_eq!(err.code, "INTERNAL_ERROR", "got {:?}: {}", err.code, err.message);
	assert!(err.message.contains("time domain was never resolved"), "{}", err.message);
}

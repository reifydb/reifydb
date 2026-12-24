// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::commit::tracker::WriteTracker;
use reifydb_flow_async::operator::{HostOperator, OperatorOutput, host::HostContext, provider::EmptyOperatorProvider};
use reifydb_model::{
	flow::operator::{FlowNode, OperatorDef},
	interface::{
		catalog::flow::{FlowEdge, FlowId},
		change::Change,
		flow::OperatorCapability,
	},
};
use reifydb_runtime::context::spawner::Spawner;
use reifydb_testing::engine::TestEngine;

use super::*;

const FLOW: FlowId = FlowId(1);

struct Sealing {
	operator: OperatorId,
	seal_span: Option<Duration>,
	member_seal_spans: Vec<Option<Duration>>,
}

impl HostOperator for Sealing {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(change.into())
	}

	fn seal_span(&self) -> Option<Duration> {
		self.seal_span
	}

	fn member_seal_spans(&self) -> Vec<Option<Duration>> {
		self.member_seal_spans.clone()
	}
}

fn seconds(seconds: i64) -> Duration {
	Duration::from_milliseconds_const(seconds * 1_000)
}

struct Probe {
	inner: FlowEngineInner,
	nodes: Vec<FlowNode>,
	edges: Vec<(u64, u64)>,
}

impl Probe {
	fn new() -> Self {
		let engine = TestEngine::new();
		Self {
			inner: FlowEngineInner::new(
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
			),
			nodes: Vec::new(),
			edges: Vec::new(),
		}
	}

	fn node(mut self, id: u64, seal_span: Option<Duration>, member_seal_spans: Vec<Option<Duration>>) -> Self {
		self.nodes.push(FlowNode::new(
			OperatorId(id),
			OperatorDef::Map {
				expressions: Vec::new(),
			},
		));
		self.inner.insert_operator(
			FLOW,
			OperatorId(id),
			Box::new(Sealing {
				operator: OperatorId(id),
				seal_span,
				member_seal_spans,
			}),
		);
		self
	}

	fn plain(self, id: u64) -> Self {
		self.node(id, None, Vec::new())
	}

	fn sealing(self, id: u64, span: Duration) -> Self {
		self.node(id, Some(span), Vec::new())
	}

	fn members(self, id: u64, spans: &[Duration]) -> Self {
		self.node(id, spans.iter().copied().max(), spans.iter().copied().map(Some).collect())
	}

	fn edge(mut self, from: u64, to: u64) -> Self {
		self.edges.push((from, to));
		self
	}

	fn check(self) -> Result<(), ValueError> {
		let mut builder = FlowDag::builder(FLOW);
		for node in self.nodes {
			builder.add_node(node);
		}
		for (id, (from, to)) in (1u64..).zip(self.edges) {
			builder.add_edge(FlowEdge::new(id, FLOW, OperatorId(from), OperatorId(to))).unwrap();
		}
		check_seal_order(&self.inner, &builder.build())
	}
}

fn group(below_short: Duration, below_long: Duration) -> Result<(), ValueError> {
	Probe::new()
		.plain(1)
		.members(2, &[seconds(10), seconds(60)])
		.sealing(3, below_short)
		.sealing(4, below_long)
		.edge(1, 2)
		.edge(2, 3)
		.edge(2, 4)
		.check()
}

fn single(window: Duration, below: Duration) -> Result<(), ValueError> {
	Probe::new().plain(1).sealing(2, window).sealing(3, below).edge(1, 2).edge(2, 3).check()
}

#[test]
fn a_member_node_is_accepted_when_every_child_path_keeps_its_own_members_order() {
	// Fails when child 0 is checked against the widest member, refusing a group its single views pass.
	assert!(single(seconds(10), seconds(20)).is_ok(), "precondition: the short single view is accepted");
	assert!(single(seconds(60), seconds(60)).is_ok(), "precondition: the long single view is accepted");

	group(seconds(20), seconds(60)).expect("a group must be accepted when each of its single views is");
}

#[test]
fn a_member_node_is_refused_when_one_child_path_seals_sooner_than_its_member() {
	// Fails when the long member's path is checked with the short member's span, letting sealed rows drop.
	assert!(single(seconds(10), seconds(20)).is_ok(), "precondition: the short single view is accepted");
	let alone = single(seconds(60), seconds(30))
		.expect_err("precondition: the long single view is refused")
		.diagnostic();

	let refused =
		group(seconds(20), seconds(30)).expect_err("the group must be refused like its long view").diagnostic();

	assert_eq!(refused.code, "FLOW_099", "the refusal must name the seal order, got: {refused:?}");
	assert_eq!(refused.message, alone.message, "the group must report the spans the single view reports");
}

#[test]
fn a_member_node_below_a_wider_seal_is_refused_for_the_member_that_is_shorter() {
	// Fails when a member's own span is not checked against what sits above the node.
	let refused = Probe::new()
		.sealing(1, seconds(30))
		.members(2, &[seconds(10), seconds(60)])
		.plain(3)
		.plain(4)
		.edge(1, 2)
		.edge(2, 3)
		.edge(2, 4)
		.check()
		.expect_err("a member sealing sooner than the operator above it must be refused")
		.diagnostic();

	assert_eq!(refused.code, "FLOW_099", "the refusal must name the seal order, got: {refused:?}");
}

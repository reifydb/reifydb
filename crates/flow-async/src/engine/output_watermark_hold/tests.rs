// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	actors::pending::Pending,
	commit::tracker::WriteTracker,
	common::{TimeDomain, WindowKind, WindowSize},
	flow::{
		dag::FlowBuilder,
		operator::{FlowNode, OperatorDef},
	},
	interface::{
		catalog::{
			flow::FlowEdge,
			id::{
				buffer::SeriesId,
				object::{TableId, ViewId},
			},
		},
		change::Change,
		flow::OperatorCapability,
	},
	operator_with::{ApplyWith, MemberWith, Windows, WithSpan},
	state::timer::TimerKind,
};
use reifydb_flow::context::FlowContext;
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{
	RuntimeContext,
	clock::{Clock, MockClock},
	spawner::Spawner,
	transaction::TransactionContext,
};
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::interceptor::interceptors::Interceptors;
use reifydb_value::{
	factory::time::at_millis,
	value::{duration::Duration, identity::IdentityId},
};

use super::*;
use crate::{
	operator::{
		HostOperator, OperatorOutput,
		apply::ApplyOperator,
		host::HostContext,
		metrics::OperatorMetricsRegistry,
		provider::EmptyOperatorProvider,
		window::operator::{WindowConfig, WindowOperator},
	},
	timer::{Timer, extension::TimerExtension, wheel::TimerWheel},
	transaction::{
		DeferredParams,
		deferred::DeferredTransaction,
		substrate::{FlowSubstrate, tests::persist},
	},
};

const FLOW: FlowId = FlowId(1);

#[derive(Debug, Clone, Copy)]
struct SourceWatermarkAdvance {
	source: OperatorId,
	at: DateTime,
}

type SourceWatermarkAdvances = Vec<SourceWatermarkAdvance>;

fn advance(source: u64, at: i64) -> SourceWatermarkAdvance {
	SourceWatermarkAdvance {
		source: OperatorId(source),
		at: at_millis(at),
	}
}

fn hold(view: u64, output_watermark: i64) -> OutputWatermarkHold {
	OutputWatermarkHold {
		object: ObjectId::View(ViewId(view)),
		output_watermark: at_millis(output_watermark),
	}
}

struct Sealing {
	operator: OperatorId,
	seal_span: Option<Duration>,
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
}

fn seconds(seconds: i64) -> Duration {
	Duration::from_milliseconds_const(seconds * 1_000)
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

fn deferred(engine: &TestEngine) -> DeferredTransaction {
	let parent = engine.begin_admin(IdentityId::system()).unwrap();
	let version = parent.version();
	DeferredTransaction::new(DeferredParams {
		ctx: Arc::new(TransactionContext::system(parent.multi.runtime_context())),
		version,
		pending: Pending::new(),
		query: Some(parent.multi.begin_query(parent.multi.generate_transaction_id()).unwrap()),
		state_query: Some(parent.multi.begin_query(parent.multi.generate_transaction_id()).unwrap()),
		catalog: Catalog::testing(),
		interceptors: Interceptors::new(),
		clock: Clock::Mock(MockClock::from_millis(0)),
		substrate: FlowSubstrate::with_dictionary(
			parent.dictionary_allocators()
				.expect("admin transaction reached a flow without a dictionary registry"),
			engine.inner().operator_state(),
			WriteTracker::detached(),
		),
		lookup: None,
	})
}

fn source(id: u64) -> FlowNode {
	FlowNode::new(
		OperatorId(id),
		OperatorDef::SourceSeries {
			series: SeriesId(id),
			time_domain: TimeDomain::Event,
		},
	)
}

fn untimed_source(id: u64) -> FlowNode {
	FlowNode::new(
		OperatorId(id),
		OperatorDef::SourceTable {
			table: TableId(id),
			time_domain: TimeDomain::None,
		},
	)
}

fn stage(id: u64) -> FlowNode {
	FlowNode::new(
		OperatorId(id),
		OperatorDef::Map {
			expressions: Vec::new(),
		},
	)
}

fn sink(id: u64) -> FlowNode {
	FlowNode::new(
		OperatorId(id),
		OperatorDef::SinkTableView {
			view: ViewId(id),
		},
	)
}

struct Harness {
	engine: TestEngine,
	inner: FlowEngineInner,
	builder: FlowBuilder,
	edges: u64,
	armed: Vec<(OperatorId, Timer)>,
}

impl Harness {
	fn new() -> Self {
		let engine = TestEngine::new();
		let inner = engine_inner(&engine);
		Self {
			engine,
			inner,
			builder: FlowDag::builder(FLOW),
			edges: 0,
			armed: Vec::new(),
		}
	}

	fn node(mut self, node: FlowNode) -> Self {
		self.builder.add_node(node);
		self
	}

	fn sealing(mut self, id: u64, seal_span: Duration) -> Self {
		self.inner.operators.insert(
			(FLOW, OperatorId(id)),
			Box::new(Sealing {
				operator: OperatorId(id),
				seal_span: Some(seal_span),
			}),
		);
		self
	}

	fn apply(mut self, id: u64, with: ApplyWith) -> Self {
		self.inner.operators.insert(
			(FLOW, OperatorId(id)),
			Box::new(
				ApplyOperator::new(
					None,
					OperatorId(id),
					Box::new(Sealing {
						operator: OperatorId(id),
						seal_span: None,
					}),
					&with,
				)
				.unwrap(),
			),
		);
		self
	}

	fn tumbling_window(mut self, id: u64, size: Duration, drop_span: Duration) -> Self {
		let window = WindowOperator::new(WindowConfig {
			parent_layout: None,
			operator: OperatorId(id),
			kind: WindowKind::Tumbling {
				size: WindowSize::Duration(size),
			},
			group_by: Vec::new(),
			aggregations: Vec::new(),
			runtime_context: RuntimeContext::testing(0, 1),
			routines: Routines::empty(),
			drop: Some(drop_span),
			immutable: None,
			ctx: Arc::new(FlowContext::default()),
		})
		.expect("the window operator must build");
		self.inner.operators.insert((FLOW, OperatorId(id)), Box::new(window));
		self
	}

	fn edge(mut self, from: u64, to: u64) -> Self {
		self.edges += 1;
		self.builder
			.add_edge(FlowEdge::new(self.edges, self.builder.id(), OperatorId(from), OperatorId(to)))
			.unwrap();
		self
	}

	fn armed(mut self, id: u64, due: i64) -> Self {
		self.armed.push((OperatorId(id), seal_timer(due)));
		self
	}

	fn registered_sink(mut self, id: u64, flow: FlowId) -> Self {
		self.inner.add_sink(flow, OperatorId(id), ObjectId::View(ViewId(id)));
		self
	}

	fn holds(self, advances: SourceWatermarkAdvances) -> OutputWatermarkHolds {
		let Harness {
			engine,
			mut inner,
			builder,
			armed,
			..
		} = self;
		inner.register_flow_dag(builder.build());
		let mut txn = deferred(&engine);
		for advance in advances {
			SourceWatermarks::advance(advance.source, &mut txn, advance.at).unwrap();
		}
		for (operator, timer) in &armed {
			txn.arm_timer(*operator, timer).unwrap();
		}
		let mut held = inner.holds(&mut txn, FLOW).unwrap();
		held.sort_by_key(|hold| hold.object);
		held
	}

	fn holds_after(
		self,
		advances: SourceWatermarkAdvances,
		prepare: impl FnOnce(&TestEngine, &mut DeferredTransaction),
	) -> OutputWatermarkHolds {
		let Harness {
			engine,
			mut inner,
			builder,
			..
		} = self;
		inner.register_flow_dag(builder.build());
		let mut txn = deferred(&engine);
		for advance in advances {
			SourceWatermarks::advance(advance.source, &mut txn, advance.at).unwrap();
		}
		prepare(&engine, &mut txn);
		let mut held = inner.holds(&mut txn, FLOW).unwrap();
		held.sort_by_key(|hold| hold.object);
		held
	}
}

fn seal_timer(due: i64) -> Timer {
	Timer {
		due: at_millis(due),
		kind: TimerKind::Seal,
		key: EncodedKey::new(Vec::new()),
	}
}

#[test]
fn an_operator_that_seals_nothing_hands_the_source_watermark_through_untouched() {
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3)
		.registered_sink(3, FLOW)
		.holds(vec![advance(1, 30_000)]);

	assert_eq!(held, vec![hold(3, 30_000)]);
}

#[test]
fn a_sealing_operator_holds_its_output_back_by_exactly_its_seal_span() {
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3)
		.sealing(2, seconds(5))
		.registered_sink(3, FLOW)
		.holds(vec![advance(1, 30_000)]);

	assert_eq!(held, vec![hold(3, 25_000)]);
}

#[test]
fn a_window_holds_its_output_back_by_its_size_plus_drop() {
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3)
		.tumbling_window(2, seconds(60), seconds(30))
		.registered_sink(3, FLOW)
		.holds(vec![advance(1, 120_000)]);

	assert_eq!(held, vec![hold(3, 30_000)]);
}

#[test]
fn an_apply_with_a_window_holds_its_output_although_the_guest_declares_none() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(seconds(60)),
			},
			None,
		),
		drop: Some(WithSpan::Duration(seconds(30))),
		forget: None,
	};
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3)
		.apply(2, with)
		.registered_sink(3, FLOW)
		.holds(vec![advance(1, 120_000)]);

	assert_eq!(held, vec![hold(3, 30_000)]);
}

#[test]
fn an_apply_with_forget_alone_holds_its_output_by_the_forget() {
	let with = ApplyWith {
		forget: Some(seconds(30)),
		..ApplyWith::default()
	};
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3)
		.apply(2, with)
		.registered_sink(3, FLOW)
		.holds(vec![advance(1, 120_000)]);

	assert_eq!(held, vec![hold(3, 90_000)]);
}

#[test]
fn chained_seal_spans_accumulate_along_the_path() {
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(stage(3))
		.node(sink(4))
		.edge(1, 2)
		.edge(2, 3)
		.edge(3, 4)
		.sealing(2, seconds(5))
		.sealing(3, seconds(4))
		.registered_sink(4, FLOW)
		.holds(vec![advance(1, 30_000)]);

	assert_eq!(held, vec![hold(4, 21_000)]);
}

#[test]
fn a_multi_input_operator_is_held_by_its_slowest_input() {
	let held = Harness::new()
		.node(source(1))
		.node(source(2))
		.node(stage(3))
		.node(sink(4))
		.edge(1, 3)
		.edge(2, 3)
		.edge(3, 4)
		.registered_sink(4, FLOW)
		.holds(vec![advance(1, 30_000), advance(2, 10_000)]);

	assert_eq!(held, vec![hold(4, 10_000)]);
}

#[test]
fn an_untimed_source_is_excluded_from_the_merge_rather_than_pinning_it_at_the_epoch() {
	let held = Harness::new()
		.node(source(1))
		.node(untimed_source(2))
		.node(stage(3))
		.node(sink(4))
		.edge(1, 3)
		.edge(2, 3)
		.edge(3, 4)
		.registered_sink(4, FLOW)
		.holds(vec![advance(1, 30_000)]);

	assert_eq!(held, vec![hold(4, 30_000)]);
}

#[test]
fn a_flow_whose_every_source_is_untimed_claims_nothing() {
	let held = Harness::new()
		.node(untimed_source(1))
		.node(stage(3))
		.node(sink(4))
		.edge(1, 3)
		.edge(3, 4)
		.registered_sink(4, FLOW)
		.holds(vec![]);

	assert!(held.is_empty());
}

#[test]
fn two_branches_of_one_flow_keep_their_own_output_watermarks() {
	let held = Harness::new()
		.node(source(1))
		.node(sink(2))
		.node(source(3))
		.node(sink(4))
		.edge(1, 2)
		.edge(3, 4)
		.registered_sink(2, FLOW)
		.registered_sink(4, FLOW)
		.holds(vec![advance(1, 30_000), advance(3, 10_000)]);

	assert_eq!(held, vec![hold(2, 30_000), hold(4, 10_000)]);
}

#[test]
fn a_flow_whose_source_never_advanced_claims_nothing() {
	let held = Harness::new().node(source(1)).node(sink(2)).edge(1, 2).registered_sink(2, FLOW).holds(Vec::new());

	assert!(held.is_empty());
}

#[test]
fn a_seal_span_deeper_than_the_watermark_holds_a_real_pre_epoch_output_watermark() {
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3)
		.sealing(2, seconds(5))
		.registered_sink(3, FLOW)
		.holds(vec![advance(1, 3_000)]);

	assert_eq!(held, vec![hold(3, -2_000)]);
}

#[test]
fn a_due_unfired_seal_timer_caps_the_hold_at_the_row_it_still_owes() {
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3)
		.sealing(2, seconds(1))
		.armed(2, 11_001)
		.registered_sink(3, FLOW)
		.holds(vec![advance(1, 40_000)]);

	assert_eq!(held, vec![hold(3, 10_000)]);
}

#[test]
fn a_due_unfired_sink_timer_caps_the_hold_below_its_due_instant() {
	let held = Harness::new()
		.node(source(1))
		.node(sink(2))
		.edge(1, 2)
		.armed(2, 10_000)
		.registered_sink(2, FLOW)
		.holds(vec![advance(1, 40_000)]);

	assert_eq!(held, vec![hold(2, 9_999)]);
}

#[test]
fn a_timer_the_watermark_has_not_reached_never_caps_the_hold() {
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3)
		.sealing(2, seconds(1))
		.armed(2, 40_001)
		.registered_sink(3, FLOW)
		.holds(vec![advance(1, 40_000)]);

	assert_eq!(held, vec![hold(3, 39_000)]);
}

#[test]
fn a_sink_belonging_to_another_flow_is_never_claimed() {
	let held = Harness::new()
		.node(source(1))
		.node(sink(2))
		.edge(1, 2)
		.registered_sink(2, FlowId(2))
		.holds(vec![advance(1, 30_000)]);

	assert!(held.is_empty());
}

fn tumbling(size: Duration) -> WindowKind {
	WindowKind::Tumbling {
		size: WindowSize::Duration(size),
	}
}

fn single_window_hold(view: u64, size: Duration, drop_span: Duration) -> OutputWatermarkHold {
	let with = ApplyWith {
		windows: Windows::Single(tumbling(size), None),
		drop: Some(WithSpan::Duration(drop_span)),
		forget: None,
	};
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(sink(view))
		.edge(1, 2)
		.edge(2, view)
		.apply(2, with)
		.registered_sink(view, FLOW)
		.holds(vec![advance(1, 7_200_000)]);
	assert_eq!(held.len(), 1, "the single window view must hold exactly one output watermark");
	held[0]
}

#[test]
fn each_child_of_a_member_node_is_held_back_by_its_own_members_span() {
	// Fails when every child gets the widest member's span, which stalls the short views of a group.
	let sizes = [seconds(10), seconds(60), seconds(3_600)];
	let with = ApplyWith {
		windows: Windows::Members(
			sizes.iter()
				.zip(10u64..)
				.map(|(size, state)| MemberWith {
					state: OperatorId(state),
					window: tumbling(*size),
					immutable: None,
				})
				.collect(),
		),
		drop: Some(WithSpan::Duration(seconds(30))),
		forget: None,
	};
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(sink(3))
		.node(sink(4))
		.node(sink(5))
		.edge(1, 2)
		.edge(2, 3)
		.edge(2, 4)
		.edge(2, 5)
		.apply(2, with)
		.registered_sink(3, FLOW)
		.registered_sink(4, FLOW)
		.registered_sink(5, FLOW)
		.holds(vec![advance(1, 7_200_000)]);

	let single: Vec<OutputWatermarkHold> =
		(3u64..).zip(sizes).map(|(view, size)| single_window_hold(view, size, seconds(30))).collect();
	assert_eq!(held, single, "child i must hold exactly what a single window of member i's size holds");
	assert_eq!(
		held,
		vec![hold(3, 7_160_000), hold(4, 7_110_000), hold(5, 3_570_000)],
		"each child trails the source by its own size plus the node's drop"
	);
}

#[test]
fn a_stage_below_a_member_child_inherits_that_childs_hold() {
	// Fails when a tail below child i reads the node's hold instead of child i's, shifting that view's watermark.
	let with = ApplyWith {
		windows: Windows::Members(vec![
			MemberWith {
				state: OperatorId(10),
				window: tumbling(seconds(10)),
				immutable: None,
			},
			MemberWith {
				state: OperatorId(11),
				window: tumbling(seconds(60)),
				immutable: None,
			},
		]),
		drop: None,
		forget: None,
	};
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(stage(3))
		.node(stage(4))
		.node(sink(5))
		.node(sink(6))
		.edge(1, 2)
		.edge(2, 3)
		.edge(2, 4)
		.edge(3, 5)
		.edge(4, 6)
		.apply(2, with)
		.registered_sink(5, FLOW)
		.registered_sink(6, FLOW)
		.holds(vec![advance(1, 120_000)]);

	assert_eq!(held, vec![hold(5, 110_000), hold(6, 60_000)]);
}

#[test]
fn an_arm_made_in_this_txn_caps_the_hold_before_it_commits() {
	// The hold runs at the end of the tick in the same txn, so reading only committed timers would skip this cap.
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3)
		.sealing(2, seconds(1))
		.registered_sink(3, FLOW)
		.holds_after(vec![advance(1, 40_000)], |_, txn| {
			txn.arm_timer(OperatorId(2), &seal_timer(11_001)).unwrap();
		});

	assert_eq!(held, vec![hold(3, 10_000)]);
}

#[test]
fn a_committed_timer_popped_in_this_txn_no_longer_caps_the_hold() {
	// Reading the shared store instead of the txn copy would still see the fired timer and hold the view back.
	let held = Harness::new()
		.node(source(1))
		.node(stage(2))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3)
		.sealing(2, seconds(1))
		.registered_sink(3, FLOW)
		.holds_after(vec![advance(1, 40_000)], |engine, txn| {
			let mut seed = deferred(engine);
			seed.arm_timer(OperatorId(2), &seal_timer(11_001)).unwrap();
			persist(&engine.inner().operator_state(), &seed.take_pending());
			let popped = TimerWheel::pop_due(OperatorId(2), txn, at_millis(40_000), usize::MAX).unwrap();
			assert_eq!(popped.len(), 1, "precondition: the committed timer is due and pops");
		});

	assert_eq!(held, vec![hold(3, 39_000)]);
}

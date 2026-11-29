// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::{
	flow::dag::FlowDag,
	interface::catalog::{
		flow::{FlowId, OperatorId},
		object::ObjectId,
	},
};
use reifydb_value::{error::ValueError, value::datetime::DateTime};

use crate::{
	engine::FlowEngineInner,
	operator::{
		BoxedHostOperator,
		state::seal::rule::{SEAL_GATE_STEP, output_watermark},
	},
	timer::registry::TimerRegistry,
	transaction::{FlowTransaction, source_watermark::SourceWatermarks},
	window::coord::ByDateTime,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputWatermarkHold {
	pub object: ObjectId,
	pub output_watermark: DateTime,
}

pub type OutputWatermarkHolds = Vec<OutputWatermarkHold>;

impl FlowEngineInner {
	pub fn holds<T: FlowTransaction>(
		&self,
		txn: &mut T,
		flow_id: FlowId,
	) -> Result<OutputWatermarkHolds, ValueError> {
		let Some(flow) = self.flows.get(&flow_id) else {
			return Ok(Vec::new());
		};

		let Some(sinks) = self.sinks_by_flow.get(&flow_id) else {
			return Ok(Vec::new());
		};

		if sinks.is_empty() {
			return Ok(Vec::new());
		}

		let topo = flow.topological_order();
		let lookups: Vec<OperatorId> = self
			.lookup_sources
			.values()
			.flatten()
			.filter(|(registered, _)| *registered == flow_id)
			.map(|(_, operator)| *operator)
			.collect();
		let sources = self.flow_watermark_sources(flow);
		let flow_watermark = if sources.is_empty() {
			None
		} else {
			Some(SourceWatermarks::flow_watermark(&sources, txn)?)
		};
		let owed = OwedTimers {
			timers: &self.timers,
			flow_watermark,
		};
		let output_watermarks = output_watermarks(txn, flow, &self.operators, topo, &lookups, &owed)?;

		let mut held: OutputWatermarkHolds = Vec::with_capacity(sinks.len());
		for (object, operator_id) in sinks.iter().copied() {
			let Some(output_watermark) = output_watermarks.get(&operator_id) else {
				continue;
			};
			if output_watermark.to_millis() == 0 {
				continue;
			}
			held.push(OutputWatermarkHold {
				object,
				output_watermark: *output_watermark,
			});
		}
		Ok(held)
	}
}

struct OwedTimers<'a> {
	timers: &'a TimerRegistry,
	flow_watermark: Option<DateTime>,
}

impl OwedTimers<'_> {
	fn cap(&self, flow: FlowId, operator: OperatorId, input: DateTime) -> DateTime {
		match (self.flow_watermark, self.timers.earliest(flow, operator)) {
			(Some(flow_watermark), Some(due)) if due <= flow_watermark => {
				input.min(due.checked_sub(SEAL_GATE_STEP).unwrap_or(due))
			}
			_ => input,
		}
	}
}

fn output_watermarks<T: FlowTransaction>(
	txn: &mut T,
	flow: &FlowDag,
	operators: &BTreeMap<(FlowId, OperatorId), BoxedHostOperator>,
	topo: &[OperatorId],
	lookups: &[OperatorId],
	owed: &OwedTimers,
) -> Result<BTreeMap<OperatorId, DateTime>, ValueError> {
	let mut computed: BTreeMap<OperatorId, DateTime> = BTreeMap::new();

	for operator_id in topo {
		let Some(node) = flow.get_operator(operator_id) else {
			continue;
		};

		let input = if node.ty.declares_time() {
			Some(SourceWatermarks::source_watermark(*operator_id, txn)?)
		} else {
			let mut merged: Option<DateTime> = None;
			for source in &node.inputs {
				let Some(output_watermark) = computed.get(source).copied() else {
					continue;
				};
				merged = Some(merged
					.map_or(output_watermark, |current: DateTime| current.min(output_watermark)));
			}
			if lookups.contains(operator_id) {
				let right = SourceWatermarks::source_watermark(*operator_id, txn)?;
				merged = Some(merged.map_or(right, |current: DateTime| current.min(right)));
			}
			merged
		};

		let Some(input) = input else {
			continue;
		};
		let input = owed.cap(flow.id, *operator_id, input);

		let output_watermark = operators
			.get(&(flow.id, *operator_id))
			.and_then(|operator| operator.seal_span())
			.map_or(input, |span| output_watermark(ByDateTime(input), span).0);

		computed.insert(*operator_id, output_watermark);
	}

	Ok(computed)
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;

	use reifydb_catalog::catalog::Catalog;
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
				id::{SeriesId, TableId, ViewId},
			},
			change::Change,
			flow::OperatorCapability,
		},
		operator_with::{ApplyWith, WithSpan},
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
			HostOperator,
			apply::ApplyOperator,
			host::HostContext,
			metrics::OperatorMetricsRegistry,
			provider::EmptyOperatorProvider,
			window::operator::{WindowConfig, WindowOperator},
		},
		timer::TimerDue,
		transaction::{DeferredParams, deferred::DeferredTransaction, substrate::FlowSubstrate},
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

		fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
			Ok(change)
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
				parent_schema: None,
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
				.add_edge(FlowEdge::new(
					self.edges,
					self.builder.id(),
					OperatorId(from),
					OperatorId(to),
				))
				.unwrap();
			self
		}

		fn armed(mut self, id: u64, due: i64) -> Self {
			self.inner.timers.fold(
				FLOW,
				vec![TimerDue {
					operator_id: OperatorId(id),
					due: at_millis(due),
				}],
			);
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
				..
			} = self;
			inner.register_flow_dag(builder.build());
			let mut txn = deferred(&engine);
			for advance in advances {
				SourceWatermarks::advance(advance.source, &mut txn, advance.at).unwrap();
			}
			let mut held = inner.holds(&mut txn, FLOW).unwrap();
			held.sort_by_key(|hold| hold.object);
			held
		}
	}

	#[test]
	fn an_operator_that_seals_nothing_hands_the_source_watermark_through_untouched() {
		// A pass-through hop that shaved anything off would make every sink lag its source for free.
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
		// Publishing the input watermark past an unsealed window lets a consumer read a bucket the operator may
		// still amend.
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
		// A window that published its input watermark would let a consumer read a bucket still open to late
		// rows.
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
		// The engine computes the seal span from the window in `with`, independent of what the guest reports.
		let with = ApplyWith {
			window: Some(WindowKind::Tumbling {
				size: WindowSize::Duration(seconds(60)),
			}),
			drop: Some(WithSpan::Duration(seconds(30))),
			immutable: None,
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
		// A missing drop defaults to the forget, otherwise a reader sees output a still accepted row can
		// change.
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
		// Each hop seals against its own input, so the lag must be the sum; a max or a re-read of the source
		// understates it.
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
		// An input still behind can emit into a bucket the merged output already claimed sealed.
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
		// A source declaring no time carries no event instant, so counting it as the epoch pins every
		// downstream window open forever.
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
		// With no timed input there is nothing to justify an output watermark, so claiming one would seal
		// windows on rows never seen.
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
		// The branches share no operator, so a flow-wide min would drag the fast sink down for nothing.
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
		// An unpublished watermark already reads as the epoch, so claiming it must never pass for a real one.
		let held = Harness::new()
			.node(source(1))
			.node(sink(2))
			.edge(1, 2)
			.registered_sink(2, FLOW)
			.holds(Vec::new());

		assert!(held.is_empty());
	}

	#[test]
	fn a_seal_span_deeper_than_the_watermark_holds_a_real_pre_epoch_output_watermark() {
		// A cutoff before 1970 is a real instant now, not a clamp, so the sink is held there.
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
		// A hold past an unfired seal timer lets a reader seal first, so the owed row is dropped as late.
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
		// An eviction still owed is output too, so the hold must stay below the instant it is due at.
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
		// A cap from a timer that is not due could never lift, since no tick fires it, and would pin readers.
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
		// The sink registry is shared across flows; claiming a neighbour's sink stamps an output watermark no
		// operator here computed.
		let held = Harness::new()
			.node(source(1))
			.node(sink(2))
			.edge(1, 2)
			.registered_sink(2, FlowId(2))
			.holds(vec![advance(1, 30_000)]);

		assert!(held.is_empty());
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::wal::lsn::Lsn;
use reifydb_flow::analyzer::FlowSummary;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::id::{
		buffer::{RingBufferId, SeriesId},
		object::TableId,
	},
};

use super::*;
use crate::progress::tracker::FlowPositionTracker;

const PRODUCER: FlowId = FlowId(1);
const READER: FlowId = FlowId(2);
const PRICES: ViewId = ViewId(10);
const LEVELS: ViewId = ViewId(11);

fn empty_graph() -> FlowDependencyGraph {
	FlowDependencyGraph {
		flows: Vec::new(),
		dependencies: Vec::new(),
		source_tables: BTreeMap::new(),
		source_views: BTreeMap::new(),
		source_ringbuffers: BTreeMap::new(),
		source_series: BTreeMap::new(),
		sink_views: BTreeMap::new(),
		lookup_views: BTreeMap::new(),
		exact_lookup_views: BTreeMap::new(),
		emit_lookup_views: BTreeMap::new(),
		from_views: BTreeMap::new(),
	}
}

fn no_views(_view_id: ViewId) -> Option<ViewKind> {
	None
}

fn none_registered(_flow_id: FlowId) -> bool {
	false
}

#[test]
fn direct_sources_route_one_to_one() {
	let mut graph = empty_graph();
	graph.source_tables.insert(TableId::persistent(1), vec![FlowId(10)]);
	graph.source_ringbuffers.insert(RingBufferId::persistent(2), vec![FlowId(10)]);
	graph.source_tables.insert(TableId::persistent(4), vec![FlowId(99)]);

	let objects = flow_source_objects(&graph, FlowId(10), &none_registered, &no_views);

	assert_eq!(
		objects.into_iter().collect::<Vec<_>>(),
		vec![ObjectId::Table(TableId::persistent(1)), ObjectId::RingBuffer(RingBufferId::persistent(2))]
	);
}

#[test]
fn registered_producer_routes_the_view_and_nothing_else() {
	let mut graph = empty_graph();
	graph.source_views.insert(ViewId(5), vec![FlowId(20)]);
	graph.sink_views.insert(ViewId(5), FlowId(10));
	graph.source_tables.insert(TableId::persistent(1), vec![FlowId(10)]);

	let registered = |f: FlowId| f == FlowId(10);
	let view_kind = |view_id: ViewId| {
		assert_eq!(view_id, ViewId(5));
		Some(ViewKind::Deferred)
	};

	let objects = flow_source_objects(&graph, FlowId(20), &registered, &view_kind);

	assert_eq!(objects.into_iter().collect::<Vec<_>>(), vec![ObjectId::View(ViewId(5))]);
}

#[test]
fn transactional_producer_view_adds_no_indirection() {
	let mut graph = empty_graph();
	graph.source_views.insert(ViewId(5), vec![FlowId(20)]);
	graph.sink_views.insert(ViewId(5), FlowId(10));
	graph.source_tables.insert(TableId::persistent(1), vec![FlowId(10)]);

	let registered = |f: FlowId| f == FlowId(10);
	let view_kind = |_view_id: ViewId| Some(ViewKind::Transactional);

	let objects = flow_source_objects(&graph, FlowId(20), &registered, &view_kind);

	assert_eq!(objects.into_iter().collect::<Vec<_>>(), vec![ObjectId::View(ViewId(5))]);
}

#[test]
fn unregistered_producer_routes_its_direct_sources() {
	let mut graph = empty_graph();
	graph.source_views.insert(ViewId(5), vec![FlowId(20)]);
	graph.sink_views.insert(ViewId(5), FlowId(10));
	graph.source_tables.insert(TableId::persistent(1), vec![FlowId(10)]);
	graph.source_ringbuffers.insert(RingBufferId::persistent(2), vec![FlowId(10)]);
	graph.source_tables.insert(TableId::persistent(7), vec![FlowId(99)]);

	let view_kind = |_view_id: ViewId| Some(ViewKind::Deferred);

	let objects = flow_source_objects(&graph, FlowId(20), &none_registered, &view_kind);

	assert_eq!(
		objects.into_iter().collect::<Vec<_>>(),
		vec![
			ObjectId::Table(TableId::persistent(1)),
			ObjectId::View(ViewId(5)),
			ObjectId::RingBuffer(RingBufferId::persistent(2)),
		]
	);
}

#[test]
fn view_missing_from_catalog_routes_view_only() {
	let mut graph = empty_graph();
	graph.source_views.insert(ViewId(5), vec![FlowId(20)]);
	graph.sink_views.insert(ViewId(5), FlowId(10));

	let registered = |f: FlowId| f == FlowId(10);

	let objects = flow_source_objects(&graph, FlowId(20), &registered, &no_views);

	assert_eq!(objects.into_iter().collect::<Vec<_>>(), vec![ObjectId::View(ViewId(5))]);
}

#[test]
fn view_without_producer_routes_view_only() {
	let mut graph = empty_graph();
	graph.source_views.insert(ViewId(5), vec![FlowId(20)]);

	let view_kind = |_view_id: ViewId| Some(ViewKind::Deferred);

	let objects = flow_source_objects(&graph, FlowId(20), &none_registered, &view_kind);

	assert_eq!(objects.into_iter().collect::<Vec<_>>(), vec![ObjectId::View(ViewId(5))]);
}

#[test]
fn a_deferred_view_gates_on_its_producer_whether_or_not_it_is_registered() {
	let mut graph = empty_graph();
	graph.source_views.insert(ViewId(5), vec![FlowId(20)]);
	graph.source_views.insert(ViewId(6), vec![FlowId(20)]);
	graph.sink_views.insert(ViewId(5), FlowId(10));
	graph.sink_views.insert(ViewId(6), FlowId(10));
	graph.source_tables.insert(TableId::persistent(1), vec![FlowId(20)]);

	let view_kind = |_view_id: ViewId| Some(ViewKind::Deferred);

	assert_eq!(
		flow_upstreams(&graph, FlowId(20), &view_kind),
		FxHashMap::from_iter([(
			FlowId(10),
			FxHashSet::from_iter([ObjectId::View(ViewId(5)), ObjectId::View(ViewId(6))])
		)]),
		"both views of one producer must share one stream, or a commit that writes both is read twice"
	);
}

#[test]
fn transactional_and_producerless_views_carry_no_gate() {
	let mut graph = empty_graph();
	graph.source_views.insert(ViewId(5), vec![FlowId(20)]);
	graph.source_views.insert(ViewId(6), vec![FlowId(20)]);
	graph.sink_views.insert(ViewId(5), FlowId(10));

	let view_kind = |view_id: ViewId| {
		if view_id == ViewId(5) {
			Some(ViewKind::Transactional)
		} else {
			Some(ViewKind::Deferred)
		}
	};

	assert!(flow_upstreams(&graph, FlowId(20), &view_kind).is_empty());
}

#[test]
fn the_admission_set_unions_every_sink_view_the_flow_owns() {
	let mut graph = empty_graph();
	graph.sink_views.insert(ViewId(5), FlowId(10));
	graph.sink_views.insert(ViewId(6), FlowId(10));
	graph.sink_views.insert(ViewId(7), FlowId(99));
	let closure = BTreeMap::from([
		(ViewId(5), BTreeSet::from([ObjectId::Table(TableId::persistent(1))])),
		(ViewId(6), BTreeSet::from([ObjectId::Table(TableId::persistent(2))])),
		(ViewId(7), BTreeSet::from([ObjectId::Table(TableId::persistent(3))])),
	]);

	let admitted = flow_completeness_objects(&graph, FlowId(10), &closure);

	assert_eq!(admitted, Some(BTreeSet::from([1, 2])), "another flow's closure must not leak in");
}

#[test]
fn a_sink_view_missing_from_the_closure_admits_everything() {
	let mut graph = empty_graph();
	graph.sink_views.insert(ViewId(5), FlowId(10));
	graph.sink_views.insert(ViewId(6), FlowId(10));
	let closure = BTreeMap::from([(ViewId(5), BTreeSet::from([ObjectId::Table(TableId::persistent(1))]))]);

	assert_eq!(
		flow_completeness_objects(&graph, FlowId(10), &closure),
		None,
		"one missing sink must forfeit the filter for the whole flow, not just for that sink"
	);
}

#[test]
fn a_flow_that_sinks_nowhere_near_a_view_admits_everything() {
	let mut graph = empty_graph();
	graph.source_tables.insert(TableId::persistent(1), vec![FlowId(10)]);

	assert_eq!(flow_completeness_objects(&graph, FlowId(10), &BTreeMap::new()), None);
}

#[test]
fn the_admission_set_is_kind_agnostic_because_an_assertion_carries_only_a_raw_id() {
	let mut graph = empty_graph();
	graph.sink_views.insert(ViewId(5), FlowId(10));
	let closure = BTreeMap::from([(ViewId(5), BTreeSet::from([ObjectId::Series(SeriesId::persistent(9))]))]);

	assert_eq!(flow_completeness_objects(&graph, FlowId(10), &closure), Some(BTreeSet::from([9])));
}

fn chain() -> FlowDependencyGraph {
	let mut graph = empty_graph();
	graph.source_tables.insert(TableId::persistent(1), vec![FlowId(10)]);
	graph.sink_views.insert(ViewId(5), FlowId(10));
	graph.source_views.insert(ViewId(5), vec![FlowId(20)]);
	graph.sink_views.insert(ViewId(6), FlowId(20));
	graph.source_views.insert(ViewId(6), vec![FlowId(30)]);
	graph.sink_views.insert(ViewId(7), FlowId(30));
	graph
}

fn all_deferred(_view_id: ViewId) -> Option<ViewKind> {
	Some(ViewKind::Deferred)
}

fn all_of(graph: &FlowDependencyGraph) -> BTreeSet<FlowId> {
	graph.sink_views.values().copied().collect()
}

#[test]
fn a_single_parent_chain_of_deferred_views_forms_one_unit_writer_first() {
	let graph = chain();
	let units = fused_units(&graph, &all_of(&graph), &all_deferred);
	assert_eq!(
		units,
		vec![FusedUnit {
			head: FlowId(10),
			members: vec![(FlowId(20), ViewId(5)), (FlowId(30), ViewId(6))],
		}]
	);
}

#[test]
fn a_fused_child_is_not_routed_its_parents_change_stream() {
	let mut graph = chain();
	graph.source_tables.insert(TableId::persistent(9), vec![FlowId(40)]);
	graph.sink_views.insert(ViewId(8), FlowId(40));
	graph.lookup_views.insert(ViewId(8), vec![FlowId(30)]);
	graph.exact_lookup_views.insert(ViewId(8), vec![FlowId(30)]);
	let unit = fused_units(&graph, &all_of(&graph), &all_deferred).remove(0);
	let upstreams = unit_upstreams(&graph, &unit, &all_deferred);
	assert!(!upstreams.contains_key(&FlowId(10)), "an in-unit parent stays an upstream");
	assert!(!upstreams.contains_key(&FlowId(20)), "an in-unit parent stays an upstream");
	assert!(upstreams.contains_key(&FlowId(40)), "an outside lookup producer must still gate the unit");
	assert_eq!(unit_lookup_producers(&graph, &unit), BTreeMap::from([(ViewId(8), FlowId(40))]));
}

#[test]
fn a_unit_has_readers_only_through_a_flow_outside_it() {
	let mut graph = chain();
	graph.source_views.insert(ViewId(7), vec![FlowId(40)]);
	graph.source_tables.insert(TableId::persistent(9), vec![FlowId(40)]);
	graph.sink_views.insert(ViewId(8), FlowId(40));
	let units = fused_units(&graph, &all_of(&graph), &all_deferred);
	assert_eq!(units.len(), 1, "the two-source reader must stay outside the unit: {units:?}");
	let unit = &units[0];
	let tracker = FlowPositionTracker::new();
	tracker.set_upstreams(unit.head, unit_upstreams(&graph, unit, &all_deferred));
	for (member, _) in &unit.members {
		tracker.set_upstreams(*member, Default::default());
	}
	tracker.set_upstreams(FlowId(40), flow_upstreams(&graph, FlowId(40), &all_deferred));
	assert!(!tracker.has_readers(FlowId(10)), "the head is read only by its own member");
	assert!(!tracker.has_readers(FlowId(20)), "the middle member is read only by its own member");
	assert!(tracker.has_readers(FlowId(30)), "the tail is read by the flow outside the unit");
}

#[test]
fn unit_formation_refuses_a_lookup_of_an_in_unit_producer() {
	let mut graph = chain();
	graph.lookup_views.insert(ViewId(5), vec![FlowId(30)]);
	let units = fused_units(&graph, &all_of(&graph), &all_deferred);
	assert_eq!(
		units,
		vec![FusedUnit {
			head: FlowId(10),
			members: vec![(FlowId(20), ViewId(5))],
		}]
	);
}

#[test]
fn unit_formation_refuses_a_second_child() {
	let mut graph = chain();
	graph.source_views.insert(ViewId(5), vec![FlowId(20), FlowId(50)]);
	graph.sink_views.insert(ViewId(9), FlowId(50));
	let units = fused_units(&graph, &all_of(&graph), &all_deferred);
	assert_eq!(
		units,
		vec![FusedUnit {
			head: FlowId(20),
			members: vec![(FlowId(30), ViewId(6))],
		}]
	);
}

#[test]
fn unit_formation_refuses_a_transactional_view_edge() {
	let graph = chain();
	let kind = |view: ViewId| {
		Some(if view == ViewId(5) {
			ViewKind::Transactional
		} else {
			ViewKind::Deferred
		})
	};
	let units = fused_units(&graph, &all_of(&graph), &kind);
	assert_eq!(
		units,
		vec![FusedUnit {
			head: FlowId(20),
			members: vec![(FlowId(30), ViewId(6))],
		}]
	);
}

fn with_flows(mut graph: FlowDependencyGraph, flows: &[(u64, bool)]) -> FlowDependencyGraph {
	graph.flows = flows
		.iter()
		.map(|&(id, collapsible_operators)| FlowSummary {
			id: FlowId(id),
			sources: Vec::new(),
			sinks: Vec::new(),
			node_count: 0,
			edge_count: 0,
			execution_order: Vec::new(),
			collapsible_operators,
		})
		.collect();
	graph
}

#[test]
fn a_flow_of_collapsible_operators_with_no_reader_collapses() {
	let mut graph = empty_graph();
	graph.sink_views.insert(ViewId(5), FlowId(10));
	graph.sink_views.insert(ViewId(6), FlowId(11));
	let graph = with_flows(graph, &[(10, true), (11, false)]);

	assert_eq!(collapsing_flows(&graph), BTreeSet::from([FlowId(10)]), "only the collapsible flow may collapse");
}

#[test]
fn a_producer_read_by_an_exact_lookup_keeps_one_layer_per_source() {
	let mut graph = empty_graph();
	graph.sink_views.insert(ViewId(5), FlowId(10));
	graph.lookup_views.insert(ViewId(5), vec![FlowId(20)]);
	graph.exact_lookup_views.insert(ViewId(5), vec![FlowId(20)]);
	let graph = with_flows(graph, &[(10, true), (20, true)]);

	assert_eq!(collapsing_flows(&graph), BTreeSet::from([FlowId(20)]));
}

#[test]
fn a_producer_read_only_by_collapsing_from_readers_collapses_with_them() {
	let mut graph = empty_graph();
	graph.sink_views.insert(ViewId(5), FlowId(10));
	graph.source_views.insert(ViewId(5), vec![FlowId(20)]);
	graph.from_views.insert(ViewId(5), vec![FlowId(20)]);
	graph.sink_views.insert(ViewId(6), FlowId(20));
	let graph = with_flows(graph, &[(10, true), (20, true)]);

	assert_eq!(collapsing_flows(&graph), BTreeSet::from([FlowId(10), FlowId(20)]));
}

#[test]
fn a_from_reader_that_needs_every_version_holds_back_every_producer_above_it() {
	let mut graph = chain();
	graph.from_views = graph.source_views.clone();
	let graph = with_flows(graph, &[(10, true), (20, true), (30, false)]);

	assert!(collapsing_flows(&graph).is_empty(), "flows 10 and 20 feed the aggregate in 30 through views");
}

#[test]
fn a_producer_read_by_a_re_emitting_lookup_collapses_even_when_the_reader_does_not() {
	let mut graph = empty_graph();
	graph.sink_views.insert(ViewId(5), FlowId(10));
	graph.lookup_views.insert(ViewId(5), vec![FlowId(20)]);
	graph.source_views.insert(ViewId(5), vec![FlowId(20)]);
	let graph = with_flows(graph, &[(10, true), (20, false)]);

	assert_eq!(collapsing_flows(&graph), BTreeSet::from([FlowId(10)]));
}

#[test]
fn a_unit_collapses_only_when_every_member_collapses() {
	let unit = FusedUnit {
		head: FlowId(10),
		members: vec![(FlowId(20), ViewId(5)), (FlowId(30), ViewId(6))],
	};

	assert!(!unit_collapses(&BTreeSet::from([FlowId(20), FlowId(30)]), &unit), "a refused head blocks the unit");
	assert!(!unit_collapses(&BTreeSet::from([FlowId(10), FlowId(20)]), &unit), "a refused tail blocks the unit");
	assert!(unit_collapses(&BTreeSet::from([FlowId(10), FlowId(20), FlowId(30)]), &unit));
}

use reifydb_flow::analyzer::FlowDependencyGraph;
use reifydb_model::interface::catalog::{flow::FlowId, id::object::ViewId, object::ObjectId, view::ViewKind};

use super::{flow_upstreams, lookup_producers};

fn graph(
	lookup_views: BTreeMap<ViewId, Vec<FlowId>>,
	source_views: BTreeMap<ViewId, Vec<FlowId>>,
) -> FlowDependencyGraph {
	FlowDependencyGraph {
		flows: Vec::new(),
		dependencies: Vec::new(),
		source_tables: BTreeMap::new(),
		source_views,
		source_ringbuffers: BTreeMap::new(),
		source_series: BTreeMap::new(),
		sink_views: BTreeMap::from([(PRICES, PRODUCER), (LEVELS, PRODUCER)]),
		exact_lookup_views: lookup_views.clone(),
		emit_lookup_views: BTreeMap::new(),
		lookup_views,
		from_views: BTreeMap::new(),
	}
}

fn deferred(_: ViewId) -> Option<ViewKind> {
	Some(ViewKind::Deferred)
}

#[test]
fn a_looked_up_view_gates_on_its_producer_with_no_view_to_read() {
	let g = graph(BTreeMap::from([(PRICES, vec![READER])]), BTreeMap::new());
	let upstreams = flow_upstreams(&g, READER, &deferred);

	assert_eq!(upstreams.len(), 1);
	assert!(upstreams.get(&PRODUCER).is_some_and(|views| views.is_empty()), "the view must not be read");
	assert_eq!(lookup_producers(&g, READER), BTreeMap::from([(PRICES, PRODUCER)]));
	assert!(lookup_producers(&g, PRODUCER).is_empty(), "the producer looks nothing up");
}

#[test]
fn a_producer_also_read_as_a_source_keeps_its_source_view() {
	let g = graph(BTreeMap::from([(PRICES, vec![READER])]), BTreeMap::from([(LEVELS, vec![READER])]));
	let upstreams = flow_upstreams(&g, READER, &deferred);

	let views = upstreams.get(&PRODUCER).expect("the producer is upstream");
	assert_eq!(views.len(), 1);
	assert!(views.contains(&ObjectId::View(LEVELS)));
}

#[test]
fn a_transactional_looked_up_view_has_no_gate() {
	let g = graph(BTreeMap::from([(PRICES, vec![READER])]), BTreeMap::new());
	let upstreams = flow_upstreams(&g, READER, &|_| Some(ViewKind::Transactional));

	assert!(upstreams.is_empty());
}

#[test]
fn a_flow_looking_up_its_own_view_is_not_gated_on_itself() {
	let g = graph(BTreeMap::from([(PRICES, vec![PRODUCER])]), BTreeMap::new());

	assert!(flow_upstreams(&g, PRODUCER, &deferred).is_empty());
	assert!(lookup_producers(&g, PRODUCER).is_empty());
}

#[test]
fn only_an_exact_reader_is_given_its_lookup_producer_but_every_reader_still_waits_on_it() {
	let opted_out = FlowId(3);
	let mut graph = graph(BTreeMap::from([(PRICES, vec![READER, opted_out])]), BTreeMap::new());
	graph.exact_lookup_views = BTreeMap::from([(PRICES, vec![READER])]);

	assert_eq!(lookup_producers(&graph, READER), BTreeMap::from([(PRICES, PRODUCER)]));
	assert!(lookup_producers(&graph, opted_out).is_empty());
	assert!(
		flow_upstreams(&graph, opted_out, &deferred).contains_key(&PRODUCER),
		"an opted-out reader must still run after its producer, or it pairs with a step-old view"
	);
}

#[test]
fn an_emitting_reader_is_given_its_lookup_producer_and_still_lets_it_collapse() {
	// Without its producer the reader cannot find the view's commit; refusing the fold would slow every backlog.
	let mut graph = with_flows(empty_graph(), &[(PRODUCER.0, true), (READER.0, true)]);
	graph.sink_views.insert(PRICES, PRODUCER);
	graph.lookup_views.insert(PRICES, vec![READER]);
	graph.emit_lookup_views.insert(PRICES, vec![READER]);

	assert_eq!(lookup_producers(&graph, READER), BTreeMap::from([(PRICES, PRODUCER)]));
	assert_eq!(collapsing_flows(&graph), BTreeSet::from([PRODUCER, READER]));
}

fn at(version: u64, head: Option<u64>) -> Option<FlowCheckpoint> {
	Some(FlowCheckpoint {
		version: CommitVersion(version),
		lsn: Lsn::new(version + 1_000),
		head: head.map(FlowId),
	})
}

fn whole_chain() -> Vec<FusedUnit> {
	vec![FusedUnit {
		head: FlowId(10),
		members: vec![(FlowId(20), ViewId(5)), (FlowId(30), ViewId(6))],
	}]
}

fn second_reader_of_the_middle_view(graph: &mut FlowDependencyGraph) {
	graph.source_views.insert(ViewId(6), vec![FlowId(30), FlowId(50)]);
	graph.sink_views.insert(ViewId(9), FlowId(50));
}

#[test]
fn a_recorded_unit_is_rebuilt_in_reading_order_not_in_id_order() {
	// A member fed before the member it reads from would get no input at all.
	let mut graph = empty_graph();
	graph.sink_views.insert(ViewId(5), FlowId(10));
	graph.source_views.insert(ViewId(5), vec![FlowId(30)]);
	graph.sink_views.insert(ViewId(6), FlowId(30));
	graph.source_views.insert(ViewId(6), vec![FlowId(20)]);
	graph.sink_views.insert(ViewId(7), FlowId(20));
	let heads = BTreeMap::from([(FlowId(20), FlowId(10)), (FlowId(30), FlowId(10))]);

	assert_eq!(
		recorded_units(&graph, &heads),
		vec![FusedUnit {
			head: FlowId(10),
			members: vec![(FlowId(30), ViewId(5)), (FlowId(20), ViewId(6))],
		}]
	);
}

#[test]
#[should_panic(expected = "flow 30 is recorded in the unit of flow 10")]
fn a_recorded_member_its_head_no_longer_feeds_stops_the_start() {
	// Silently started apart it would apply again what it already applied inside the unit.
	let mut graph = chain();
	graph.source_views.insert(ViewId(6), Vec::new());

	recorded_units(&graph, &BTreeMap::from([(FlowId(20), FlowId(10)), (FlowId(30), FlowId(10))]));
}

#[test]
fn a_recorded_unit_stays_whole_when_a_view_inside_it_got_a_second_reader() {
	// A member split off at the start reads from the log what it already applied inside the unit.
	let mut graph = chain();
	second_reader_of_the_middle_view(&mut graph);
	let checkpoints = BTreeMap::from([
		(FlowId(10), at(34, None)),
		(FlowId(20), at(34, Some(10))),
		(FlowId(30), at(34, Some(10))),
		(FlowId(50), at(34, None)),
	]);

	assert_eq!(units_at_start(&graph, &checkpoints, &all_deferred), whole_chain());
}

#[test]
fn an_unrecorded_flow_starts_apart_even_at_the_checkpoint_of_its_head() {
	// A tick commit moves no checkpoint, so equal checkpoints never prove the flow read everything.
	let checkpoints = BTreeMap::from([
		(FlowId(10), at(34, None)),
		(FlowId(20), at(34, Some(10))),
		(FlowId(30), at(34, None)),
	]);

	assert_eq!(
		units_at_start(&chain(), &checkpoints, &all_deferred),
		vec![FusedUnit {
			head: FlowId(10),
			members: vec![(FlowId(20), ViewId(5))],
		}]
	);
}

#[test]
fn flows_that_never_ran_still_start_as_one_unit() {
	// Without it every fresh chain backfills one commit per view.
	let checkpoints = BTreeMap::from([(FlowId(10), None), (FlowId(20), None), (FlowId(30), None)]);

	assert_eq!(units_at_start(&chain(), &checkpoints, &all_deferred), whole_chain());
}

#[test]
fn a_flow_that_never_ran_starts_apart_from_a_head_that_did() {
	// Fused, it is fed only what the head emits from now on and never gets the rows before.
	let checkpoints =
		BTreeMap::from([(FlowId(10), at(34, None)), (FlowId(20), at(34, Some(10))), (FlowId(30), None)]);

	assert_eq!(
		units_at_start(&chain(), &checkpoints, &all_deferred),
		vec![FusedUnit {
			head: FlowId(10),
			members: vec![(FlowId(20), ViewId(5))],
		}]
	);
}

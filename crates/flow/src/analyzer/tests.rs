// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::{JoinType, TimeDomain, WindowKind, WindowSize},
	flow::{
		dag::FlowDag,
		operator::{FlowNode, OperatorDef},
	},
	interface::catalog::{
		flow::{FlowEdge, FlowId, OperatorId},
		id::{
			buffer::RingBufferId,
			object::{TableId, ViewId},
		},
	},
	operator_with::{AggregateWith, ApplyWith, Emit, JoinWith, LookupWith, WindowWith, Windows},
	row::{JoinPick, JoinSpans},
	sort::{SortDirection, SortKey},
};
use reifydb_value::{fragment::Fragment, value::duration::Duration};

use super::*;

fn create_test_flow_with_nodes(id: u64, node_types: Vec<OperatorDef>) -> FlowDag {
	let mut builder = FlowDag::builder(FlowId(id));

	for (i, node_type) in node_types.into_iter().enumerate() {
		let node = FlowNode::new(OperatorId(i as u64 + 1), node_type);
		builder.add_node(node);
	}

	builder.build()
}

#[test]
fn test_analyze_single_flow_with_table_source() {
	let mut analyzer = FlowGraphAnalyzer::new();

	let flow = create_test_flow_with_nodes(
		1,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(100),
				time_domain: TimeDomain::Processing,
			},
			OperatorDef::SinkTableView {
				view: ViewId(200),
			},
		],
	);

	let summary = analyzer.add(flow);

	assert_eq!(summary.id, FlowId(1));
	assert_eq!(summary.sources, vec![ObjectReference::Table(TableId::persistent(100))]);
	assert_eq!(summary.sinks, vec![SinkReference::View(ViewId(200))]);
	assert_eq!(summary.node_count, 2);
	assert_eq!(analyzer.flows().len(), 1);
}

#[test]
fn test_analyze_single_flow_with_view_source() {
	let mut analyzer = FlowGraphAnalyzer::new();

	let flow = create_test_flow_with_nodes(
		2,
		vec![
			OperatorDef::SourceView {
				view: ViewId(300),
			},
			OperatorDef::Filter {
				conditions: vec![],
			},
			OperatorDef::SinkTableView {
				view: ViewId(400),
			},
		],
	);

	let summary = analyzer.add(flow);

	assert_eq!(summary.id, FlowId(2));
	assert_eq!(summary.sources, vec![ObjectReference::View(ViewId(300))]);
	assert_eq!(summary.sinks, vec![SinkReference::View(ViewId(400))]);
	assert_eq!(summary.node_count, 3);
	assert_eq!(analyzer.flows().len(), 1);
}

#[test]
fn test_analyze_flow_with_multiple_sources_and_sinks() {
	let mut analyzer = FlowGraphAnalyzer::new();

	let flow = create_test_flow_with_nodes(
		3,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(500),
				time_domain: TimeDomain::Processing,
			},
			OperatorDef::SourceView {
				view: ViewId(600),
			},
			OperatorDef::Join {
				join_type: JoinType::Inner,
				left: vec![],
				right: vec![],
				alias: None,
				natural: false,
				with: JoinWith::default(),
			},
			OperatorDef::SinkTableView {
				view: ViewId(700),
			},
			OperatorDef::SinkTableView {
				view: ViewId(800),
			},
		],
	);

	let summary = analyzer.add(flow);

	assert_eq!(summary.id, FlowId(3));
	assert_eq!(summary.sources.len(), 2);
	assert!(summary.sources.contains(&ObjectReference::Table(TableId::persistent(500))));
	assert!(summary.sources.contains(&ObjectReference::View(ViewId(600))));
	assert_eq!(summary.sinks.len(), 2);
	assert!(summary.sinks.contains(&SinkReference::View(ViewId(700))));
	assert!(summary.sinks.contains(&SinkReference::View(ViewId(800))));
}

#[test]
fn test_get_sources() {
	let flow = create_test_flow_with_nodes(
		4,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(100),
				time_domain: TimeDomain::Processing,
			},
			OperatorDef::SourceView {
				view: ViewId(200),
			},
			OperatorDef::SourceInlineData {},
			OperatorDef::Filter {
				conditions: vec![],
			},
		],
	);

	let sources = FlowGraphAnalyzer::get_sources(&flow);

	assert_eq!(sources.len(), 2);
	assert!(sources.contains(&ObjectReference::Table(TableId::persistent(100))));
	assert!(sources.contains(&ObjectReference::View(ViewId(200))));
}

#[test]
fn test_get_sinks() {
	let flow = create_test_flow_with_nodes(
		5,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(100),
				time_domain: TimeDomain::Processing,
			},
			OperatorDef::SinkTableView {
				view: ViewId(200),
			},
			OperatorDef::SinkTableView {
				view: ViewId(300),
			},
		],
	);

	let sinks = FlowGraphAnalyzer::get_sinks(&flow);

	assert_eq!(sinks.len(), 2);
	assert!(sinks.contains(&SinkReference::View(ViewId(200))));
	assert!(sinks.contains(&SinkReference::View(ViewId(300))));
}

#[test]
fn test_calculate_dependency_graph_simple() {
	let mut analyzer = FlowGraphAnalyzer::new();

	let flow1 = create_test_flow_with_nodes(
		1,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(100),
				time_domain: TimeDomain::Processing,
			},
			OperatorDef::SinkTableView {
				view: ViewId(200),
			},
		],
	);

	let flow2 = create_test_flow_with_nodes(
		2,
		vec![
			OperatorDef::SourceView {
				view: ViewId(200),
			},
			OperatorDef::SinkTableView {
				view: ViewId(300),
			},
		],
	);

	analyzer.add(flow1);
	analyzer.add(flow2);
	let dependency_graph = analyzer.get_dependency_graph();

	assert_eq!(dependency_graph.flows.len(), 2);
	assert_eq!(dependency_graph.dependencies.len(), 1);

	let dependency = &dependency_graph.dependencies[0];
	assert_eq!(dependency.source_flow, FlowId(1));
	assert_eq!(dependency.target_flow, FlowId(2));
	assert_eq!(dependency.via_view, ViewId(200));

	assert_eq!(dependency_graph.source_tables.get(&TableId::persistent(100)).unwrap(), &vec![FlowId(1)]);
	assert_eq!(dependency_graph.source_views.get(&ViewId(200)).unwrap(), &vec![FlowId(2)]);
	assert_eq!(dependency_graph.sink_views.get(&ViewId(200)).unwrap(), &FlowId(1));
	assert_eq!(dependency_graph.sink_views.get(&ViewId(300)).unwrap(), &FlowId(2));
}

#[test]
fn test_calculate_dependency_graph_complex() {
	let mut analyzer = FlowGraphAnalyzer::new();

	let flow1 = create_test_flow_with_nodes(
		1,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(100),
				time_domain: TimeDomain::Processing,
			},
			OperatorDef::SinkTableView {
				view: ViewId(200),
			},
		],
	);

	let flow2 = create_test_flow_with_nodes(
		2,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(101),
				time_domain: TimeDomain::Processing,
			},
			OperatorDef::SinkTableView {
				view: ViewId(201),
			},
		],
	);

	let flow3 = create_test_flow_with_nodes(
		3,
		vec![
			OperatorDef::SourceView {
				view: ViewId(200),
			},
			OperatorDef::SourceView {
				view: ViewId(201),
			},
			OperatorDef::SinkTableView {
				view: ViewId(300),
			},
		],
	);

	analyzer.add(flow1);
	analyzer.add(flow2);
	analyzer.add(flow3);
	let dependency_graph = analyzer.get_dependency_graph();

	assert_eq!(dependency_graph.flows.len(), 3);
	assert_eq!(dependency_graph.dependencies.len(), 2);

	let mut dependencies_found = 0;
	for dependency in &dependency_graph.dependencies {
		if dependency.target_flow == FlowId(3) {
			dependencies_found += 1;
			assert!(dependency.source_flow == FlowId(1) || dependency.source_flow == FlowId(2));
			assert!(dependency.via_view == ViewId(200) || dependency.via_view == ViewId(201));
		}
	}
	assert_eq!(dependencies_found, 2);
}

#[test]
fn test_no_self_dependencies() {
	let mut analyzer = FlowGraphAnalyzer::new();

	let flow = create_test_flow_with_nodes(
		1,
		vec![
			OperatorDef::SourceView {
				view: ViewId(100),
			},
			OperatorDef::SinkTableView {
				view: ViewId(100),
			},
		],
	);

	analyzer.add(flow);
	let dependency_graph = analyzer.get_dependency_graph();

	assert_eq!(dependency_graph.flows.len(), 1);
	assert_eq!(dependency_graph.dependencies.len(), 0);
}

#[test]
fn a_source_table_indexes_every_flow_that_reads_it() {
	let mut analyzer = FlowGraphAnalyzer::new();

	let flow1 = create_test_flow_with_nodes(
		1,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(100),
				time_domain: TimeDomain::Processing,
			},
			OperatorDef::SinkTableView {
				view: ViewId(200),
			},
		],
	);

	let flow2 = create_test_flow_with_nodes(
		2,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(100),
				time_domain: TimeDomain::Processing,
			},
			OperatorDef::SinkTableView {
				view: ViewId(201),
			},
		],
	);

	let flow3 = create_test_flow_with_nodes(
		3,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(101),
				time_domain: TimeDomain::Processing,
			},
			OperatorDef::SinkTableView {
				view: ViewId(202),
			},
		],
	);

	analyzer.add(flow1);
	analyzer.add(flow2);
	analyzer.add(flow3);
	let dependency_graph = analyzer.get_dependency_graph();

	let flows_using_table_100 = &dependency_graph.source_tables[&TableId::persistent(100)];
	assert_eq!(flows_using_table_100.len(), 2);
	assert!(flows_using_table_100.contains(&FlowId(1)));
	assert!(flows_using_table_100.contains(&FlowId(2)));

	let flows_using_table_101 = &dependency_graph.source_tables[&TableId::persistent(101)];
	assert_eq!(flows_using_table_101.len(), 1);
	assert!(flows_using_table_101.contains(&FlowId(3)));

	assert!(!dependency_graph.source_tables.contains_key(&TableId::persistent(999)));
}

#[test]
fn test_upstream_closure_chain() {
	let mut analyzer = FlowGraphAnalyzer::new();
	analyzer.add(create_test_flow_with_nodes(
		1,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(100),
				time_domain: TimeDomain::Processing,
			},
			OperatorDef::SinkTableView {
				view: ViewId(200),
			},
		],
	));
	analyzer.add(create_test_flow_with_nodes(
		2,
		vec![
			OperatorDef::SourceView {
				view: ViewId(200),
			},
			OperatorDef::SinkTableView {
				view: ViewId(300),
			},
		],
	));

	let closure = analyzer.get_dependency_graph().upstream_closure();

	assert_eq!(
		closure[&ViewId(200)],
		BTreeSet::from([ObjectId::Table(TableId::persistent(100))]),
		"direct source only"
	);
	assert_eq!(
		closure[&ViewId(300)],
		BTreeSet::from([ObjectId::Table(TableId::persistent(100)), ObjectId::View(ViewId(200))]),
		"transitive closure must reach through the intermediate view to the table"
	);
}

#[test]
fn test_upstream_closure_diamond() {
	let mut analyzer = FlowGraphAnalyzer::new();
	analyzer.add(create_test_flow_with_nodes(
		1,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(100),
				time_domain: TimeDomain::Processing,
			},
			OperatorDef::SinkTableView {
				view: ViewId(200),
			},
		],
	));
	analyzer.add(create_test_flow_with_nodes(
		2,
		vec![
			OperatorDef::SourceView {
				view: ViewId(200),
			},
			OperatorDef::SinkTableView {
				view: ViewId(201),
			},
		],
	));
	analyzer.add(create_test_flow_with_nodes(
		3,
		vec![
			OperatorDef::SourceView {
				view: ViewId(200),
			},
			OperatorDef::SinkTableView {
				view: ViewId(202),
			},
		],
	));
	analyzer.add(create_test_flow_with_nodes(
		4,
		vec![
			OperatorDef::SourceView {
				view: ViewId(201),
			},
			OperatorDef::SourceView {
				view: ViewId(202),
			},
			OperatorDef::SinkTableView {
				view: ViewId(203),
			},
		],
	));

	let closure = analyzer.get_dependency_graph().upstream_closure();

	assert_eq!(
		closure[&ViewId(203)],
		BTreeSet::from([
			ObjectId::Table(TableId::persistent(100)),
			ObjectId::View(ViewId(200)),
			ObjectId::View(ViewId(201)),
			ObjectId::View(ViewId(202)),
		]),
		"diamond must merge both branches and dedupe the shared root"
	);
}

#[test]
fn test_upstream_closure_stops_at_unregistered_producer() {
	let mut analyzer = FlowGraphAnalyzer::new();
	analyzer.add(create_test_flow_with_nodes(
		1,
		vec![
			OperatorDef::SourceView {
				view: ViewId(900),
			},
			OperatorDef::SinkTableView {
				view: ViewId(300),
			},
		],
	));

	let closure = analyzer.get_dependency_graph().upstream_closure();

	assert_eq!(
		closure[&ViewId(300)],
		BTreeSet::from([ObjectId::View(ViewId(900))]),
		"an unregistered producer is an async boundary, included only as a leaf"
	);
	assert!(!closure.contains_key(&ViewId(900)), "views this graph does not produce get no entry");
}

#[test]
fn test_upstream_closure_cycle_terminates() {
	let mut analyzer = FlowGraphAnalyzer::new();
	analyzer.add(create_test_flow_with_nodes(
		1,
		vec![
			OperatorDef::SourceView {
				view: ViewId(300),
			},
			OperatorDef::SinkTableView {
				view: ViewId(200),
			},
		],
	));
	analyzer.add(create_test_flow_with_nodes(
		2,
		vec![
			OperatorDef::SourceView {
				view: ViewId(200),
			},
			OperatorDef::SinkTableView {
				view: ViewId(300),
			},
		],
	));

	let closure = analyzer.get_dependency_graph().upstream_closure();

	assert_eq!(closure[&ViewId(200)], BTreeSet::from([ObjectId::View(ViewId(200)), ObjectId::View(ViewId(300))]));
	assert_eq!(closure[&ViewId(300)], BTreeSet::from([ObjectId::View(ViewId(200)), ObjectId::View(ViewId(300))]));
}

fn lookup(right: LookupObject) -> OperatorDef {
	OperatorDef::Lookup {
		join_type: JoinType::Inner,
		right,
		left: vec![],
		alias: None,
		with: LookupWith::default(),
	}
}

fn lookup_reader_and_producer() -> FlowGraphAnalyzer {
	let mut analyzer = FlowGraphAnalyzer::new();
	analyzer.add(create_test_flow_with_nodes(
		10,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(100),
				time_domain: TimeDomain::Processing,
			},
			OperatorDef::SinkTableView {
				view: ViewId(500),
			},
		],
	));
	analyzer.add(create_test_flow_with_nodes(
		20,
		vec![
			OperatorDef::SourceTable {
				table: TableId::persistent(200),
				time_domain: TimeDomain::Processing,
			},
			lookup(LookupObject::Table(TableId::persistent(300))),
			lookup(LookupObject::View(ViewId(500))),
			lookup(LookupObject::View(ViewId(500))),
			OperatorDef::SinkTableView {
				view: ViewId(600),
			},
		],
	));
	analyzer
}

#[test]
fn test_lookup_view_is_listed_once_per_reader_and_never_as_a_source() {
	let analyzer = lookup_reader_and_producer();
	let graph = analyzer.get_dependency_graph();

	assert_eq!(
		graph.lookup_views.get(&ViewId(500)),
		Some(&vec![FlowId(20)]),
		"two lookups on one view list the reader once"
	);
	assert!(!graph.source_views.contains_key(&ViewId(500)), "a lookup view must stay out of source_views");
	assert!(
		!graph.source_tables.contains_key(&TableId::persistent(300)),
		"a lookup table must stay out of source_tables"
	);
	assert_eq!(graph.lookup_views.len(), 1, "a table read by a lookup is not a lookup view");
}

#[test]
fn test_lookup_view_makes_its_producer_an_upstream_dependency() {
	let analyzer = lookup_reader_and_producer();
	let graph = analyzer.get_dependency_graph();

	let via_lookup: Vec<_> = graph.dependencies.iter().filter(|d| d.via_view == ViewId(500)).collect();
	assert_eq!(via_lookup.len(), 1, "one dependency per lookup view and reader: {:?}", graph.dependencies);
	assert_eq!(via_lookup[0].source_flow, FlowId(10));
	assert_eq!(via_lookup[0].target_flow, FlowId(20));
}

#[test]
fn test_upstream_closure_walks_through_a_lookup_view() {
	let analyzer = lookup_reader_and_producer();

	let closure = analyzer.get_dependency_graph().upstream_closure();

	assert_eq!(
		closure[&ViewId(600)],
		BTreeSet::from([
			ObjectId::Table(TableId::persistent(200)),
			ObjectId::View(ViewId(500)),
			ObjectId::Table(TableId::persistent(100)),
		]),
		"the lookup view and its producer's source are upstream; the looked-up table is not"
	);
}

#[test]
fn test_removing_the_reader_clears_its_lookup_views() {
	let mut analyzer = lookup_reader_and_producer();

	analyzer.remove(FlowId(20));

	assert!(analyzer.get_dependency_graph().lookup_views.is_empty());
	assert!(analyzer.get_dependency_graph().dependencies.is_empty());
}

fn one_operator_flow(operator: OperatorDef) -> FlowSummary {
	FlowGraphAnalyzer::new().add(create_test_flow_with_nodes(1, vec![operator]))
}

fn join_with(with: JoinWith) -> OperatorDef {
	OperatorDef::Join {
		join_type: JoinType::Inner,
		left: vec![],
		right: vec![],
		alias: None,
		natural: false,
		with,
	}
}

fn lookup_with(with: LookupWith) -> OperatorDef {
	OperatorDef::Lookup {
		join_type: JoinType::Left,
		right: LookupObject::Table(TableId::persistent(9)),
		left: vec![],
		alias: None,
		with,
	}
}

fn second() -> Duration {
	Duration::from_seconds(1).unwrap()
}

#[test]
fn every_operator_whose_final_state_ignores_in_between_versions_marks_its_flow_collapsible() {
	let column_pick = JoinPick {
		keys: vec![SortKey {
			column: Fragment::internal("tvl"),
			direction: SortDirection::Desc,
		}],
	};
	let allowed = vec![
		(
			"source table",
			OperatorDef::SourceTable {
				table: TableId::persistent(1),
				time_domain: TimeDomain::Processing,
			},
		),
		(
			"source view",
			OperatorDef::SourceView {
				view: ViewId(2),
			},
		),
		(
			"source ring buffer",
			OperatorDef::SourceRingBuffer {
				ringbuffer: RingBufferId::persistent(3),
				time_domain: TimeDomain::Processing,
			},
		),
		(
			"filter",
			OperatorDef::Filter {
				conditions: vec![],
			},
		),
		(
			"map",
			OperatorDef::Map {
				expressions: vec![],
			},
		),
		(
			"extend",
			OperatorDef::Extend {
				expressions: vec![],
			},
		),
		(
			"sink table view",
			OperatorDef::SinkTableView {
				view: ViewId(4),
			},
		),
		("hash join", join_with(JoinWith::default())),
		(
			"latest join",
			join_with(JoinWith {
				pick: Some(JoinPick::latest()),
				..JoinWith::default()
			}),
		),
		(
			"earliest join",
			join_with(JoinWith {
				pick: Some(JoinPick::earliest()),
				..JoinWith::default()
			}),
		),
		(
			"column pick join",
			join_with(JoinWith {
				pick: Some(column_pick),
				..JoinWith::default()
			}),
		),
		(
			"join emit after",
			join_with(JoinWith {
				emit: Emit::After(second()),
				..JoinWith::default()
			}),
		),
		(
			"join emit off, not exact",
			join_with(JoinWith {
				emit: Emit::Off,
				pick: Some(JoinPick::latest()),
				exact: false,
				..JoinWith::default()
			}),
		),
		("lookup emit on", lookup_with(LookupWith::default())),
		(
			"lookup emit off, not exact",
			lookup_with(LookupWith {
				emit: Emit::Off,
				exact: false,
				..LookupWith::default()
			}),
		),
		(
			"lookup emit after",
			lookup_with(LookupWith {
				emit: Emit::After(second()),
				..LookupWith::default()
			}),
		),
	];
	for (name, operator) in allowed {
		assert!(one_operator_flow(operator).collapsible_operators, "{name} must allow a collapse");
	}
}

#[test]
fn an_operator_that_needs_every_version_keeps_its_flow_from_collapsing() {
	let span = second;
	let refused = vec![
		("append", OperatorDef::Append {}),
		(
			"aggregate",
			OperatorDef::Aggregate {
				by: vec![],
				map: vec![],
				with: AggregateWith {},
			},
		),
		(
			"window",
			OperatorDef::Window {
				group_by: vec![],
				aggregations: vec![],
				with: WindowWith {
					windows: Windows::Single(
						WindowKind::Tumbling {
							size: WindowSize::Slots(2),
						},
						None,
					),
					drop: None,
				},
			},
		),
		(
			"apply",
			OperatorDef::Apply {
				operator: "custom".to_string(),
				params: vec![],
				with: ApplyWith::default(),
			},
		),
		(
			"sink ring buffer view",
			OperatorDef::SinkRingBufferView {
				view: ViewId(5),
				capacity: 4,
			},
		),
		(
			"left join emit on",
			OperatorDef::Join {
				join_type: JoinType::Left,
				left: vec![],
				right: vec![],
				alias: None,
				natural: false,
				with: JoinWith::default(),
			},
		),
		(
			"join emit off, exact",
			join_with(JoinWith {
				emit: Emit::Off,
				pick: Some(JoinPick::latest()),
				exact: true,
				..JoinWith::default()
			}),
		),
		(
			"join with forget",
			join_with(JoinWith {
				forget: Some(JoinSpans {
					left: None,
					right: Some(span()),
				}),
				..JoinWith::default()
			}),
		),
		(
			"join with drop",
			join_with(JoinWith {
				drop: Some(JoinSpans {
					left: Some(span()),
					right: None,
				}),
				..JoinWith::default()
			}),
		),
		(
			"lookup with drop",
			lookup_with(LookupWith {
				drop: Some(span()),
				..LookupWith::default()
			}),
		),
		(
			"lookup emit off, exact",
			lookup_with(LookupWith {
				emit: Emit::Off,
				exact: true,
				..LookupWith::default()
			}),
		),
		(
			"lookup with forget",
			lookup_with(LookupWith {
				forget: Some(span()),
				..LookupWith::default()
			}),
		),
	];
	for (name, operator) in refused {
		assert!(!one_operator_flow(operator).collapsible_operators, "{name} must refuse a collapse");
	}
}

#[test]
fn an_emit_off_left_join_still_collapses() {
	let operator = OperatorDef::Join {
		join_type: JoinType::Left,
		left: vec![],
		right: vec![],
		alias: None,
		natural: true,
		with: JoinWith {
			emit: Emit::Off,
			exact: false,
			..JoinWith::default()
		},
	};
	assert!(one_operator_flow(operator).collapsible_operators);
}

#[test]
fn an_emit_on_latest_left_join_collapses() {
	let operator = OperatorDef::Join {
		join_type: JoinType::Left,
		left: vec![],
		right: vec![],
		alias: None,
		natural: false,
		with: JoinWith {
			pick: Some(JoinPick::latest()),
			..JoinWith::default()
		},
	};
	assert!(one_operator_flow(operator).collapsible_operators);
}

#[test]
fn one_refused_operator_keeps_a_flow_of_allowed_ones_from_collapsing() {
	let summary = FlowGraphAnalyzer::new().add(create_test_flow_with_nodes(
		1,
		vec![
			OperatorDef::SourceView {
				view: ViewId(2),
			},
			lookup_with(LookupWith {
				emit: Emit::Off,
				exact: true,
				..LookupWith::default()
			}),
			OperatorDef::SinkTableView {
				view: ViewId(4),
			},
		],
	));
	assert!(!summary.collapsible_operators);
}

#[test]
fn only_an_exact_lookup_lists_its_reader_as_an_exact_reader_once() {
	let mut analyzer = FlowGraphAnalyzer::new();
	let emit_off = || {
		lookup_with(LookupWith {
			emit: Emit::Off,
			exact: true,
			..LookupWith::default()
		})
	};
	let opted_out = || {
		lookup_with(LookupWith {
			emit: Emit::Off,
			exact: false,
			..LookupWith::default()
		})
	};
	let on_view = |operator: OperatorDef| match operator {
		OperatorDef::Lookup {
			join_type,
			left,
			alias,
			with,
			..
		} => OperatorDef::Lookup {
			join_type,
			right: LookupObject::View(ViewId(500)),
			left,
			alias,
			with,
		},
		other => other,
	};
	analyzer.add(create_test_flow_with_nodes(1, vec![on_view(emit_off()), on_view(emit_off())]));
	analyzer.add(create_test_flow_with_nodes(2, vec![on_view(lookup_with(LookupWith::default()))]));
	analyzer.add(create_test_flow_with_nodes(3, vec![emit_off()]));
	analyzer.add(create_test_flow_with_nodes(4, vec![on_view(opted_out())]));

	let graph = analyzer.get_dependency_graph();
	assert_eq!(graph.lookup_views.get(&ViewId(500)), Some(&vec![FlowId(1), FlowId(2), FlowId(4)]));
	assert_eq!(
		graph.exact_lookup_views,
		BTreeMap::from([(ViewId(500), vec![FlowId(1)])]),
		"an emit-on reader, an opted-out reader or a table lookup must never count as an exact view reader"
	);
}

#[test]
fn only_an_emitting_view_lookup_lists_its_reader_as_an_emit_reader_once() {
	// A reader missing here gets no producer history, so it cannot find the commit its view row landed in.
	let on_view = |emit: Emit, exact: bool| OperatorDef::Lookup {
		join_type: JoinType::Left,
		right: LookupObject::View(ViewId(500)),
		left: vec![],
		alias: None,
		with: LookupWith {
			emit,
			exact,
			..LookupWith::default()
		},
	};
	let mut analyzer = FlowGraphAnalyzer::new();
	analyzer.add(create_test_flow_with_nodes(1, vec![on_view(Emit::On, false), on_view(Emit::On, false)]));
	analyzer.add(create_test_flow_with_nodes(2, vec![on_view(Emit::After(second()), false)]));
	analyzer.add(create_test_flow_with_nodes(3, vec![on_view(Emit::Off, true)]));
	analyzer.add(create_test_flow_with_nodes(4, vec![on_view(Emit::Off, false)]));
	analyzer.add(create_test_flow_with_nodes(5, vec![lookup_with(LookupWith::default())]));

	assert_eq!(
		analyzer.get_dependency_graph().emit_lookup_views,
		BTreeMap::from([(ViewId(500), vec![FlowId(1), FlowId(2)])])
	);
}

#[test]
fn a_view_feeding_only_a_lookup_right_side_is_not_a_from_read() {
	let mut builder = FlowDag::builder(FlowId(1));
	builder.add_node(FlowNode::new(
		OperatorId(1),
		OperatorDef::SourceTable {
			table: TableId::persistent(1),
			time_domain: TimeDomain::Processing,
		},
	));
	builder.add_node(FlowNode::new(
		OperatorId(2),
		OperatorDef::SourceView {
			view: ViewId(500),
		},
	));
	builder.add_node(FlowNode::new(OperatorId(3), lookup_with(LookupWith::default())));
	builder.add_node(FlowNode::new(
		OperatorId(4),
		OperatorDef::SourceView {
			view: ViewId(501),
		},
	));
	builder.add_node(FlowNode::new(OperatorId(5), OperatorDef::Append {}));
	builder.add_edge(FlowEdge::new(1, FlowId(1), OperatorId(1), OperatorId(3))).unwrap();
	builder.add_edge(FlowEdge::new(2, FlowId(1), OperatorId(2), OperatorId(3))).unwrap();
	builder.add_edge(FlowEdge::new(3, FlowId(1), OperatorId(3), OperatorId(5))).unwrap();
	builder.add_edge(FlowEdge::new(4, FlowId(1), OperatorId(4), OperatorId(5))).unwrap();
	let mut analyzer = FlowGraphAnalyzer::new();
	analyzer.add(builder.build());

	let graph = analyzer.get_dependency_graph();
	assert!(graph.source_views.contains_key(&ViewId(500)), "precondition: the lookup right side is a source");
	assert_eq!(
		graph.from_views,
		BTreeMap::from([(ViewId(501), vec![FlowId(1)])]),
		"only the appended view is read from, the looked up view is not"
	);
}

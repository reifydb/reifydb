// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::{flow::FlowToCreate, name::NameAllowed};
use reifydb_catalog_impl::{
	test_utils::{create_namespace, create_view},
	testing_catalog,
};
use reifydb_model::{
	common::JoinType,
	flow::{
		dag::FlowBuilder,
		operator::{FlowNode, LookupObject},
	},
	interface::catalog::{
		flow::{FlowEdge, OperatorId},
		id::object::TableId,
	},
	operator_with::{Emit, JoinWith, LookupWith},
	row::JoinSpans,
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{fragment::Fragment, value::duration::Duration};

use super::*;

const FLOW: FlowId = FlowId(9_999);

fn table(id: u64, time_domain: TimeDomain) -> FlowNode {
	FlowNode::new(
		OperatorId(id),
		OperatorDef::SourceTable {
			table: TableId::persistent(id),
			time_domain,
		},
	)
}

fn view_source(id: u64, view: ViewId) -> FlowNode {
	FlowNode::new(
		OperatorId(id),
		OperatorDef::SourceView {
			view,
		},
	)
}

fn source_table(time_domain: TimeDomain) -> OperatorDef {
	OperatorDef::SourceTable {
		table: TableId::persistent(1),
		time_domain,
	}
}

fn upstream(txn: &mut AdminTransaction, name: &str, sources: Vec<OperatorDef>) -> ViewId {
	let view = create_view(txn, "test", name, &[]);
	let catalog = testing_catalog();
	let mut builder = FlowDag::builder(catalog.next_flow_id(txn).unwrap());
	for source in sources {
		builder.add_node(FlowNode::new(catalog.next_operator_id(txn).unwrap(), source));
	}
	catalog.create_flow(
		txn,
		FlowToCreate {
			name: Fragment::internal(name),
			namespace: view.namespace(),
			allowed: NameAllowed {
				view: Some(view.id()),
				..NameAllowed::default()
			},
		},
		builder.build(),
	)
	.unwrap();
	view.id()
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
	builder: FlowBuilder,
	edges: u64,
}

impl Harness {
	fn new() -> Self {
		Self {
			builder: FlowDag::builder(FLOW),
			edges: 0,
		}
	}

	fn node(mut self, node: FlowNode) -> Self {
		self.builder.add_node(node);
		self
	}

	fn edge(mut self, from: u64, to: u64) -> Self {
		self.edges += 1;
		self.builder
			.add_edge(FlowEdge::new(self.edges, self.builder.id(), OperatorId(from), OperatorId(to)))
			.unwrap();
		self
	}

	fn resolve(self, txn: &mut AdminTransaction) -> Result<TimeDomain, ValueError> {
		source_time_domain(&testing_catalog(), &mut Transaction::Admin(txn), &self.builder.build())
	}

	fn domain(self, txn: &mut AdminTransaction) -> TimeDomain {
		self.resolve(txn).unwrap()
	}
}

#[test]
fn a_single_event_source_resolves_to_event() {
	let mut txn = create_test_admin_transaction();

	let domain = Harness::new().node(table(1, TimeDomain::Event)).node(sink(2)).edge(1, 2).domain(&mut txn);

	assert_eq!(domain, TimeDomain::Event);
}

#[test]
fn every_source_must_be_event_for_the_flow_to_be_event() {
	let mut txn = create_test_admin_transaction();

	let domain = Harness::new()
		.node(table(1, TimeDomain::Event))
		.node(table(2, TimeDomain::Processing))
		.node(sink(3))
		.edge(1, 3)
		.edge(2, 3)
		.domain(&mut txn);

	assert_eq!(domain, TimeDomain::Processing);
}

#[test]
fn a_processing_source_is_not_upgraded_by_an_event_source_discovered_later() {
	let mut txn = create_test_admin_transaction();

	let domain = Harness::new()
		.node(table(1, TimeDomain::Processing))
		.node(table(2, TimeDomain::Event))
		.node(sink(3))
		.edge(1, 3)
		.edge(2, 3)
		.domain(&mut txn);

	assert_eq!(domain, TimeDomain::Processing);
}

#[test]
fn a_view_source_over_a_processing_flow_supplies_processing_time() {
	let mut txn = create_test_admin_transaction();
	create_namespace(&mut txn, "test");
	let quiet = upstream(&mut txn, "quiet", vec![source_table(TimeDomain::Processing)]);

	let domain = Harness::new().node(view_source(1, quiet)).node(sink(2)).edge(1, 2).domain(&mut txn);

	assert_eq!(domain, TimeDomain::Processing);
}

#[test]
fn a_view_source_supplies_the_event_time_of_the_flow_that_fills_it() {
	let mut txn = create_test_admin_transaction();
	create_namespace(&mut txn, "test");
	let trades = upstream(&mut txn, "trades", vec![source_table(TimeDomain::Event)]);

	let domain = Harness::new().node(view_source(1, trades)).node(sink(2)).edge(1, 2).domain(&mut txn);

	assert_eq!(domain, TimeDomain::Event);
}

#[test]
fn a_view_source_resolves_through_a_chain_of_views() {
	let mut txn = create_test_admin_transaction();
	create_namespace(&mut txn, "test");
	let trades = upstream(&mut txn, "trades", vec![source_table(TimeDomain::Event)]);
	let price = upstream(
		&mut txn,
		"price",
		vec![OperatorDef::SourceView {
			view: trades,
		}],
	);

	let domain = Harness::new().node(view_source(1, price)).node(sink(2)).edge(1, 2).domain(&mut txn);

	assert_eq!(domain, TimeDomain::Event);
}

#[test]
fn a_processing_time_source_two_views_up_still_drags_the_chain_down() {
	let mut txn = create_test_admin_transaction();
	create_namespace(&mut txn, "test");
	let mixed = upstream(
		&mut txn,
		"mixed",
		vec![source_table(TimeDomain::Event), source_table(TimeDomain::Processing)],
	);
	let price = upstream(
		&mut txn,
		"price",
		vec![OperatorDef::SourceView {
			view: mixed,
		}],
	);

	let domain = Harness::new().node(view_source(1, price)).node(sink(2)).edge(1, 2).domain(&mut txn);

	assert_eq!(domain, TimeDomain::Processing);
}

#[test]
fn the_same_view_read_twice_in_one_flow_is_not_mistaken_for_a_cycle() {
	let mut txn = create_test_admin_transaction();
	create_namespace(&mut txn, "test");
	let trades = upstream(&mut txn, "trades", vec![source_table(TimeDomain::Event)]);

	let domain = Harness::new()
		.node(view_source(1, trades))
		.node(view_source(2, trades))
		.node(sink(3))
		.edge(1, 3)
		.edge(2, 3)
		.domain(&mut txn);

	assert_eq!(domain, TimeDomain::Event);
}

#[test]
fn a_view_source_with_no_flow_behind_it_is_an_error_not_a_silent_none() {
	let mut txn = create_test_admin_transaction();
	create_namespace(&mut txn, "test");
	let orphan = create_view(&mut txn, "test", "orphan", &[]).id();

	let result = Harness::new().node(view_source(1, orphan)).node(sink(2)).edge(1, 2).resolve(&mut txn);

	assert!(result.is_err(), "a view with no flow must not resolve to a domain");
}

fn lookup(id: u64, forget: Option<Duration>) -> FlowNode {
	FlowNode::new(
		OperatorId(id),
		OperatorDef::Lookup {
			join_type: JoinType::Inner,
			right: LookupObject::Table(TableId::persistent(9_000)),
			left: vec![],
			alias: None,
			with: LookupWith {
				drop: None,
				forget,
				emit: Emit::Off,
				exact: false,
			},
		},
	)
}

fn join(id: u64, left: Option<Duration>, right: Option<Duration>) -> FlowNode {
	FlowNode::new(
		OperatorId(id),
		OperatorDef::Join {
			join_type: JoinType::Left,
			left: vec![],
			right: vec![],
			alias: None,
			natural: false,
			with: JoinWith {
				forget: Some(JoinSpans {
					left,
					right,
				}),
				..JoinWith::default()
			},
		},
	)
}

fn check_event_time(harness: Harness, txn: &mut AdminTransaction) -> Result<(), ValueError> {
	check_join_drop_requirements(&testing_catalog(), &mut Transaction::Admin(txn), &harness.builder.build())
}

#[test]
fn a_lookup_forget_over_a_processing_source_is_rejected_with_flow_049() {
	let mut txn = create_test_admin_transaction();
	let harness = Harness::new()
		.node(table(1, TimeDomain::Processing))
		.node(lookup(2, Some(Duration::from_seconds(10).unwrap())))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3);

	let err = check_event_time(harness, &mut txn).expect_err("a lookup forget needs event time");

	assert_eq!(err.diagnostic().code, "FLOW_049");
}

#[test]
fn a_lookup_forget_over_an_event_source_is_accepted() {
	let mut txn = create_test_admin_transaction();
	let harness = Harness::new()
		.node(table(1, TimeDomain::Event))
		.node(lookup(2, Some(Duration::from_seconds(10).unwrap())))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3);

	check_event_time(harness, &mut txn).expect("event time satisfies a lookup forget");
}

#[test]
fn a_lookup_without_forget_does_not_demand_event_time() {
	let mut txn = create_test_admin_transaction();
	let harness = Harness::new()
		.node(table(1, TimeDomain::Processing))
		.node(lookup(2, None))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3);

	check_event_time(harness, &mut txn).expect("no forget means no event-time requirement");
}

#[test]
fn a_lookup_forget_fed_by_a_processing_source_is_rejected_with_flow_049() {
	let mut txn = create_test_admin_transaction();
	let harness = Harness::new()
		.node(table(1, TimeDomain::Processing))
		.node(table(2, TimeDomain::Event))
		.node(join(3, None, None))
		.node(lookup(4, Some(Duration::from_seconds(10).unwrap())))
		.node(sink(5))
		.edge(1, 3)
		.edge(2, 3)
		.edge(3, 4)
		.edge(4, 5);

	let err = check_event_time(harness, &mut txn).expect_err("a processing-time row would outlive the forget");

	assert_eq!(err.diagnostic().code, "FLOW_049");
}

#[test]
fn a_join_forget_on_a_side_fed_by_a_processing_source_is_rejected_with_flow_049() {
	let mut txn = create_test_admin_transaction();
	let harness = Harness::new()
		.node(table(1, TimeDomain::Processing))
		.node(table(2, TimeDomain::Event))
		.node(join(3, Some(Duration::from_seconds(10).unwrap()), None))
		.node(sink(4))
		.edge(1, 3)
		.edge(2, 3)
		.edge(3, 4);

	let err = check_event_time(harness, &mut txn).expect_err("the left side holds processing-time rows");

	assert_eq!(err.diagnostic().code, "FLOW_049");
}

#[test]
fn a_drop_alone_on_a_processing_side_is_rejected_with_flow_049() {
	let mut txn = create_test_admin_transaction();
	let span = Some(Duration::from_seconds(10).unwrap());
	let drop_only_join = FlowNode::new(
		OperatorId(3),
		OperatorDef::Join {
			join_type: JoinType::Left,
			left: vec![],
			right: vec![],
			alias: None,
			natural: false,
			with: JoinWith {
				drop: Some(JoinSpans {
					left: span,
					right: None,
				}),
				..JoinWith::default()
			},
		},
	);
	let harness = Harness::new()
		.node(table(1, TimeDomain::Processing))
		.node(table(2, TimeDomain::Event))
		.node(drop_only_join)
		.node(sink(4))
		.edge(1, 3)
		.edge(2, 3)
		.edge(3, 4);

	let err = check_event_time(harness, &mut txn).expect_err("the left side holds processing-time rows");

	assert_eq!(err.diagnostic().code, "FLOW_049");
}

#[test]
fn a_join_forget_on_an_event_side_is_accepted_beside_a_processing_side() {
	let mut txn = create_test_admin_transaction();
	let harness = Harness::new()
		.node(table(1, TimeDomain::Processing))
		.node(table(2, TimeDomain::Event))
		.node(join(3, None, Some(Duration::from_seconds(10).unwrap())))
		.node(sink(4))
		.edge(1, 3)
		.edge(2, 3)
		.edge(3, 4);

	check_event_time(harness, &mut txn).expect("the forget right side is fed by event time only");
}

#[test]
fn a_lookup_forget_over_a_view_of_a_mixed_time_flow_is_rejected_with_flow_049() {
	let mut txn = create_test_admin_transaction();
	create_namespace(&mut txn, "test");
	let mixed = upstream(
		&mut txn,
		"mixed",
		vec![source_table(TimeDomain::Processing), source_table(TimeDomain::Event)],
	);
	let harness = Harness::new()
		.node(view_source(1, mixed))
		.node(lookup(2, Some(Duration::from_seconds(10).unwrap())))
		.node(sink(3))
		.edge(1, 2)
		.edge(2, 3);

	let err = check_event_time(harness, &mut txn).expect_err("the view carries processing-time rows");

	assert_eq!(err.diagnostic().code, "FLOW_049");
}

fn join_time_of(left: TimeDomain, right: TimeDomain) -> JoinTime {
	let mut txn = create_test_admin_transaction();
	let flow = Harness::new()
		.node(table(1, left))
		.node(table(2, right))
		.node(join(3, None, None))
		.node(sink(4))
		.edge(1, 3)
		.edge(2, 3)
		.edge(3, 4)
		.builder
		.build();
	join_time(&testing_catalog(), &mut Transaction::Admin(&mut txn), &flow, OperatorId(3)).unwrap()
}

#[test]
fn an_event_left_side_joined_to_a_processing_right_side_keeps_the_left_time() {
	// Otherwise every enriched event row takes wall-clock time and event windows downstream collapse.
	assert_eq!(join_time_of(TimeDomain::Event, TimeDomain::Processing), JoinTime::Left);
}

#[test]
fn an_event_right_side_joined_to_a_processing_left_side_keeps_the_right_time() {
	// The event side must win whichever input it is, never the wall clock.
	assert_eq!(join_time_of(TimeDomain::Processing, TimeDomain::Event), JoinTime::Right);
}

#[test]
fn two_sides_of_the_same_domain_keep_the_newer_time() {
	// D13 still holds inside one domain: a joined row is as new as its newest input.
	assert_eq!(join_time_of(TimeDomain::Event, TimeDomain::Event), JoinTime::Newer);
	assert_eq!(join_time_of(TimeDomain::Processing, TimeDomain::Processing), JoinTime::Newer);
}

#[test]
fn a_side_fed_by_a_mixed_time_view_counts_as_processing() {
	// A side with any processing source has wall-clock rows, so the pure event side must keep its time.
	let mut txn = create_test_admin_transaction();
	create_namespace(&mut txn, "test");
	let mixed = upstream(
		&mut txn,
		"mixed",
		vec![source_table(TimeDomain::Processing), source_table(TimeDomain::Event)],
	);
	let flow = Harness::new()
		.node(view_source(1, mixed))
		.node(table(2, TimeDomain::Event))
		.node(join(3, None, None))
		.node(sink(4))
		.edge(1, 3)
		.edge(2, 3)
		.edge(3, 4)
		.builder
		.build();

	let time = join_time(&testing_catalog(), &mut Transaction::Admin(&mut txn), &flow, OperatorId(3)).unwrap();

	assert_eq!(time, JoinTime::Right);
}

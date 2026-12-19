// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{shape::RowFamily, view::Row};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion, TimeDomain, TimeSource},
	flow::{
		dag::{FlowBuilder, FlowDag},
		operator::{FlowNode, OperatorDef},
	},
	interface::{
		catalog::{
			column::{Column, ColumnIndex, columns_layout},
			flow::{FlowEdge, FlowId, OperatorId},
			id::{
				column::ColumnId,
				object::{NamespaceId, TableId, ViewId},
			},
			namespace::Namespace,
			object::ObjectId,
			table::Table,
			view::{TableView, View, ViewKind},
		},
		change::{Change, ChangeOrigin, Diff},
	},
};
use reifydb_routine_abi::{registry::Routines, value_call::border_layout};
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_rql_expression::Expression;
use reifydb_runtime::context::{
	RuntimeContext,
	clock::{Clock, MockClock},
	spawner::Spawner,
};
use reifydb_testing_flow::rows::{row_values, sparse_rows_of};
use reifydb_value::{
	factory::time::at_millis,
	value::{
		Value, constraint::TypeConstraint, row_number::RowNumber, system_columns::SystemColumn,
		value_type::ValueType,
	},
};

use super::build;
use crate::testing::TestingTx;

const TABLE: TableId = TableId(1);
const VIEW: ViewId = ViewId(2);
const SINK: ViewId = ViewId(9);

fn columns() -> Vec<Column> {
	vec![Column {
		id: ColumnId(1),
		name: "v".to_string(),
		constraint: TypeConstraint::of(ValueType::Int64),
		properties: Vec::new(),
		index: ColumnIndex(0),
		auto_increment: false,
		dictionary_id: None,
	}]
}

fn memory_txn() -> TestingTx {
	let mut txn = TestingTx::default();
	txn.tables.insert(
		TABLE,
		Table {
			id: TABLE,
			namespace: NamespaceId(1),
			name: "t".to_string(),
			columns: columns(),
			primary_key: None,
			partition_by: Vec::new(),
			time: TimeSource::None,
		},
	);
	txn.namespaces.insert(
		NamespaceId(1),
		Namespace::Local {
			id: NamespaceId(1),
			name: "ns".to_string(),
			local_name: "ns".to_string(),
			parent_id: NamespaceId::ROOT,
		},
	);
	txn.views.insert(
		VIEW,
		View::Table(TableView {
			id: VIEW,
			namespace: NamespaceId(1),
			name: "u".to_string(),
			kind: ViewKind::Transactional,
			columns: columns(),
			primary_key: None,
			partition_by: Vec::new(),
			sort: Vec::new(),
		}),
	);
	txn.views.insert(
		SINK,
		View::Table(TableView {
			id: SINK,
			namespace: NamespaceId(1),
			name: "s".to_string(),
			kind: ViewKind::Transactional,
			columns: columns(),
			primary_key: None,
			partition_by: Vec::new(),
			sort: Vec::new(),
		}),
	);
	txn
}

fn flow(nodes: Vec<(u64, OperatorDef)>, edges: &[(u64, u64)]) -> FlowDag {
	let mut builder = FlowBuilder::new(FlowId(1));
	for (id, ty) in nodes {
		builder.add_node(FlowNode::new(id, ty));
	}
	for (index, (source, target)) in edges.iter().enumerate() {
		builder.add_edge(FlowEdge::new(index as u64, builder.id(), *source, *target)).unwrap();
	}
	builder.build()
}

fn expressions(rql: &[&str]) -> Vec<Expression> {
	rql.iter().flat_map(|text| parse_expression(text).expect("the expression parses")).collect()
}

fn runtime_context() -> RuntimeContext {
	RuntimeContext::builder(Spawner::inline()).clock(Clock::Mock(MockClock::from_millis(0))).build()
}

fn source_table() -> OperatorDef {
	OperatorDef::SourceTable {
		table: TABLE,
		time_domain: TimeDomain::None,
	}
}

fn sink() -> OperatorDef {
	OperatorDef::SinkTableView {
		view: SINK,
	}
}

fn rows(rows: &[(u64, i64)]) -> Vec<Row> {
	// Lifted rows follow the source layout, otherwise the source has no commit version slot to stamp.
	let layout = border_layout(&columns_layout(&columns(), RowFamily::Table).unwrap()).unwrap();
	let rows = rows
		.iter()
		.map(|(row, v)| {
			vec![
				("v", Value::Int64(*v)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(*row)),
				(SystemColumn::CreatedAt.name(), Value::DateTime(at_millis(10))),
				(SystemColumn::UpdatedAt.name(), Value::DateTime(at_millis(20))),
				(SystemColumn::Time.name(), Value::DateTime(at_millis(30))),
			]
		})
		.collect();
	sparse_rows_of(&layout, rows)
}

fn row_number(value: Value) -> RowNumber {
	match value {
		Value::Uint64(n) => RowNumber(n),
		other => panic!("a row number must be a uint64, got {other:?}"),
	}
}

#[test]
fn build_returns_every_parent_before_its_children_and_builds_the_sink_last() {
	let flow = flow(
		vec![
			(1, sink()),
			(
				2,
				OperatorDef::Filter {
					conditions: expressions(&["v > 50"]),
				},
			),
			(
				3,
				OperatorDef::SourceView {
					view: VIEW,
				},
			),
			(5, source_table()),
			(7, OperatorDef::Append {}),
		],
		&[(5, 7), (3, 7), (7, 2), (2, 1)],
	);
	let expected: Vec<OperatorId> = flow.topological_order().to_vec();

	let nodes = build(&mut memory_txn(), &flow, &Routines::empty(), &runtime_context()).unwrap();

	assert_eq!(expected.len(), 5);
	assert_eq!(expected.last(), Some(&OperatorId(1)));
	assert_eq!(nodes.iter().map(|(id, _)| *id).collect::<Vec<_>>(), expected);
	assert!(nodes.iter().all(|(id, node)| node.id() == *id));
}

#[test]
fn a_source_filter_map_chain_drops_the_rows_the_filter_refuses_and_keeps_row_numbers() {
	let flow = flow(
		vec![
			(1, source_table()),
			(
				2,
				OperatorDef::Filter {
					conditions: expressions(&["v > 50"]),
				},
			),
			(
				3,
				OperatorDef::Map {
					expressions: expressions(&["v", "doubled: v * 2"]),
				},
			),
			(4, sink()),
		],
		&[(1, 2), (2, 3), (3, 4)],
	);
	let mut txn = memory_txn();
	let mut nodes = build(&mut txn, &flow, &Routines::empty(), &runtime_context()).unwrap();
	let mut change = Change::from_object(
		ObjectId::table(TABLE),
		ChangeVersion::from(CommitVersion(1)),
		vec![Diff::insert(rows(&[(1, 10), (2, 60), (3, 70)]))],
		at_millis(0),
	);

	for (_, node) in nodes.iter_mut().filter(|(id, _)| *id != OperatorId(4)) {
		change = node.apply(&mut txn, change).unwrap();
	}

	assert_eq!(change.origin, ChangeOrigin::Flow(OperatorId(3)));
	assert_eq!(change.diffs.len(), 1);
	let Diff::Insert {
		post,
		..
	} = &change.diffs[0]
	else {
		panic!("an insert must reach the end of the chain as an insert: {:?}", change.diffs[0]);
	};
	let (_, map) = nodes.iter().find(|(id, _)| *id == OperatorId(3)).expect("the map node is built");
	let output = map.output_layout().unwrap().expect("the map has an output layout");
	assert_eq!(
		row_values(&output, post, SystemColumn::RowNumbers.name())
			.into_iter()
			.map(row_number)
			.collect::<Vec<_>>(),
		&[RowNumber(2), RowNumber(3)]
	);
	assert_eq!(output.user_layout().unwrap().columns()[1].name, "doubled");
	assert_eq!(
		row_values(&output, post, "doubled").iter().map(Value::to_string).collect::<Vec<_>>(),
		vec!["120", "140"]
	);
}

#[test]
fn a_sort_reports_its_parents_schema_so_operators_below_it_keep_the_column_types() {
	let flow = flow(
		vec![
			(1, source_table()),
			(
				2,
				OperatorDef::Sort {
					by: Vec::new(),
				},
			),
			(3, sink()),
		],
		&[(1, 2), (2, 3)],
	);

	let nodes = build(&mut memory_txn(), &flow, &Routines::empty(), &runtime_context()).unwrap();

	let source = nodes[0].1.output_layout().unwrap().map(|layout| layout.user_layout().unwrap());
	let sort = nodes[1].1.output_layout().unwrap().map(|layout| layout.user_layout().unwrap());
	assert!(source.is_some());
	assert_eq!(format!("{:?}", sort), format!("{:?}", source));
}

#[test]
fn build_rejects_a_sort_without_an_input_edge_instead_of_sorting_nothing() {
	let flow = flow(
		vec![(
			1,
			OperatorDef::Sort {
				by: Vec::new(),
			},
		)],
		&[],
	);

	let Err(err) = build(&mut memory_txn(), &flow, &Routines::empty(), &runtime_context()) else {
		panic!("a sort with no input edge must not build");
	};

	assert_eq!(err.code, "FLOW_028");
}

#[test]
fn build_rejects_a_sink_without_an_input_edge_instead_of_writing_nothing() {
	let flow = flow(vec![(1, sink())], &[]);

	let Err(err) = build(&mut memory_txn(), &flow, &Routines::empty(), &runtime_context()) else {
		panic!("a sink with no input edge must not build");
	};

	assert_eq!(err.code, "FLOW_028");
}

#[test]
#[should_panic(expected = "transactional flow FlowId(1) holds unsupported operator 2")]
fn build_refuses_an_operator_transactional_views_cannot_run() {
	let flow = flow(
		vec![
			(1, source_table()),
			(
				2,
				OperatorDef::Take {
					limit: 1,
				},
			),
			(3, sink()),
		],
		&[(1, 2), (2, 3)],
	);

	build(&mut memory_txn(), &flow, &Routines::empty(), &runtime_context()).unwrap();
}

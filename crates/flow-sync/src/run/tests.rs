// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeSet;

use reifydb_codec::row::{
	shape::{RowFamily, id::RowShapeId},
	view::Row,
};
use reifydb_flow::operator::sink::view::row_key;
use reifydb_model::{
	common::{TimeDomain, TimeSource},
	flow::{
		dag::{FlowBuilder, FlowDag},
		operator::{FlowNode, OperatorDef},
	},
	interface::{
		catalog::{
			column::{Column, ColumnIndex, columns_layout, view_layout},
			flow::{FlowEdge, FlowId},
			id::{
				column::ColumnId,
				object::{NamespaceId, TableId, ViewId},
			},
			namespace::Namespace,
			object::ObjectId,
			table::Table,
			view::{TableView, View, ViewKind},
		},
		change::Diff,
	},
	row::row_shape_from_columns,
};
use reifydb_routine_abi::{registry::Routines, value_call::border_layout};
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_rql_expression::Expression;
use reifydb_runtime::context::{
	RuntimeContext,
	clock::{Clock, MockClock},
	spawner::Spawner,
};
use reifydb_testing::flow::rows::{row_values, sparse_rows_of};
use reifydb_value::{
	factory::time::at_millis,
	value::{
		Value, constraint::TypeConstraint, row_number::RowNumber, system_columns::SystemColumn,
		value_type::ValueType,
	},
};

use super::run;
use crate::testing::TestingTx;

const TABLE: TableId = TableId::persistent(1);
const VIEW: ViewId = ViewId(2);
const DOWNSTREAM: ViewId = ViewId(3);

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

fn transactional_view(id: ViewId) -> View {
	View::Table(TableView {
		id,
		namespace: NamespaceId(1),
		name: format!("view_{}", id.0),
		kind: ViewKind::Transactional,
		columns: columns(),
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: Vec::new(),
		sort: Vec::new(),
	})
}

fn memory_txn(flows: Vec<FlowDag>) -> TestingTx {
	let mut txn = TestingTx::default();
	txn.tables.insert(
		TABLE,
		Table {
			id: TABLE,
			namespace: NamespaceId(1),
			name: "t".to_string(),
			columns: columns(),
			row_shape: RowShapeId(1),
			primary_key: None,
			partition_by: Vec::new(),
			time: TimeSource::Processing,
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
	txn.views.insert(VIEW, transactional_view(VIEW));
	txn.views.insert(DOWNSTREAM, transactional_view(DOWNSTREAM));
	txn.flows = flows;
	txn
}

fn flow(id: u64, nodes: Vec<(u64, OperatorDef)>, edges: &[(u64, u64)]) -> FlowDag {
	let mut builder = FlowBuilder::new(FlowId(id));
	for (node, ty) in nodes {
		builder.add_node(FlowNode::new(node, ty));
	}
	for (index, (source, target)) in edges.iter().enumerate() {
		builder.add_edge(FlowEdge::new(index as u64, builder.id(), *source, *target)).unwrap();
	}
	builder.build()
}

fn expressions(rql: &[&str]) -> Vec<Expression> {
	rql.iter().flat_map(|text| parse_expression(text).expect("the expression parses")).collect()
}

fn filter(rql: &str) -> OperatorDef {
	OperatorDef::Filter {
		conditions: expressions(&[rql]),
	}
}

fn source_table() -> OperatorDef {
	OperatorDef::SourceTable {
		table: TABLE,
		time_domain: TimeDomain::Processing,
	}
}

fn sink(view: ViewId) -> OperatorDef {
	OperatorDef::SinkTableView {
		view,
	}
}

fn table_into_view(id: u64) -> FlowDag {
	flow(id, vec![(1, source_table()), (2, filter("v > 50")), (3, sink(VIEW))], &[(1, 2), (2, 3)])
}

fn view_into_downstream(id: u64) -> FlowDag {
	flow(
		id,
		vec![
			(
				1,
				OperatorDef::SourceView {
					view: VIEW,
				},
			),
			(2, filter("v > 60")),
			(3, sink(DOWNSTREAM)),
		],
		&[(1, 2), (2, 3)],
	)
}

fn runtime_context() -> RuntimeContext {
	RuntimeContext::builder(Spawner::inline()).clock(Clock::Mock(MockClock::from_millis(0))).build()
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
				(SystemColumn::Time.name(), Value::DateTime(at_millis(10))),
			]
		})
		.collect();
	sparse_rows_of(&layout, rows)
}

fn table_entry(diff: Diff) -> (ObjectId, Diff) {
	(ObjectId::table(TABLE), diff)
}

fn run_all(txn: &mut TestingTx) {
	run(txn, &Routines::empty(), &runtime_context()).unwrap();
}

fn stored(txn: &TestingTx, view: ViewId, row: u64) -> Option<Value> {
	let shape = row_shape_from_columns(RowFamily::Table, &columns());
	txn.rows.get(&row_key(transactional_view(view).storage_id(), RowNumber(row)))
		.map(|bytes| shape.get_value(bytes, 0))
}

fn row_numbers(diff: &Diff) -> Vec<RowNumber> {
	// Every view here has the same columns, so one view layout reads what any of them emitted.
	let layout = view_layout(&transactional_view(VIEW)).unwrap();
	row_values(
		&layout,
		diff.post().or(diff.pre()).expect("every diff carries columns"),
		SystemColumn::RowNumbers.name(),
	)
	.into_iter()
	.map(|value| match value {
		Value::Uint64(n) => RowNumber(n),
		other => panic!("a row number must be a uint64, got {other:?}"),
	})
	.collect()
}

fn emitted_to(txn: &TestingTx, view: ViewId) -> Vec<&Diff> {
	txn.emitted.iter().filter(|(target, _)| *target == view).map(|(_, diff)| diff).collect()
}

#[test]
fn table_inserts_updates_and_removes_reach_the_view_through_a_filter_as_rows_and_emitted_diffs() {
	let mut txn = memory_txn(vec![table_into_view(1)]);
	txn.entries.push(table_entry(Diff::insert(rows(&[(1, 10), (2, 60), (3, 70)]))));

	run_all(&mut txn);

	assert_eq!(txn.rows.len(), 2);
	assert_eq!(stored(&txn, VIEW, 2), Some(Value::Int64(60)));
	assert_eq!(stored(&txn, VIEW, 3), Some(Value::Int64(70)));
	assert_eq!(txn.emitted.len(), 1);
	assert!(matches!(txn.emitted[0].1, Diff::Insert { .. }));
	assert_eq!(row_numbers(&txn.emitted[0].1), vec![RowNumber(2), RowNumber(3)]);

	txn.entries.push(table_entry(Diff::update(rows(&[(2, 60)]), rows(&[(2, 65)]))));
	txn.entries.push(table_entry(Diff::remove(rows(&[(3, 70)]))));

	run_all(&mut txn);

	assert_eq!(txn.rows.len(), 1);
	assert_eq!(stored(&txn, VIEW, 2), Some(Value::Int64(65)));
	assert_eq!(stored(&txn, VIEW, 3), None);
	let second_pass: Vec<&Diff> = txn.emitted[1..].iter().map(|(_, diff)| diff).collect();
	assert_eq!(second_pass.len(), 2);
	assert!(second_pass
		.iter()
		.any(|diff| matches!(diff, Diff::Update { .. }) && row_numbers(diff) == vec![RowNumber(2)]));
	assert!(second_pass
		.iter()
		.any(|diff| matches!(diff, Diff::Remove { .. }) && row_numbers(diff) == vec![RowNumber(3)]));
}

#[test]
fn a_view_reading_another_transactional_view_is_maintained_in_the_same_pass_even_when_listed_first() {
	let mut txn = memory_txn(vec![view_into_downstream(1), table_into_view(2)]);
	txn.entries.push(table_entry(Diff::insert(rows(&[(1, 10), (2, 60), (3, 70)]))));

	run_all(&mut txn);

	assert_eq!(txn.emitted.iter().map(|(view, _)| *view).collect::<Vec<_>>(), vec![VIEW, DOWNSTREAM]);
	assert_eq!(stored(&txn, DOWNSTREAM, 3), Some(Value::Int64(70)));
	assert_eq!(stored(&txn, DOWNSTREAM, 2), None);
	assert_eq!(row_numbers(emitted_to(&txn, DOWNSTREAM)[0]), vec![RowNumber(3)]);
}

#[test]
fn an_append_diamond_writes_one_view_row_per_branch_and_source_row_and_emits_each_once() {
	let diamond = flow(
		1,
		vec![
			(1, source_table()),
			(2, filter("v > 0")),
			(3, filter("v > 5")),
			(4, OperatorDef::Append {}),
			(5, sink(VIEW)),
		],
		&[(1, 2), (1, 3), (2, 4), (3, 4), (4, 5)],
	);
	let mut txn = memory_txn(vec![diamond]);
	txn.entries.push(table_entry(Diff::insert(rows(&[(1, 10), (2, 20)]))));

	run_all(&mut txn);

	let emitted: Vec<RowNumber> = emitted_to(&txn, VIEW).into_iter().flat_map(row_numbers).collect();
	let distinct: BTreeSet<RowNumber> = emitted.iter().copied().collect();
	assert_eq!(emitted.len(), 4);
	assert_eq!(distinct.len(), 4);
	assert_eq!(txn.rows.len(), 4);
	for row in distinct {
		assert!(stored(&txn, VIEW, row.0).is_some(), "emitted row {} must be stored", row.0);
	}
}

#[test]
fn run_reads_only_entries_past_the_cursor_and_leaves_it_past_the_view_diffs_it_emitted() {
	let mut txn = memory_txn(vec![table_into_view(1)]);
	txn.entries.push(table_entry(Diff::insert(rows(&[(9, 90)]))));
	txn.cursor = 1;
	txn.entries.push(table_entry(Diff::insert(rows(&[(1, 60)]))));

	run_all(&mut txn);

	assert_eq!(txn.entries.len(), 3);
	assert_eq!(txn.entries[2].0, ObjectId::view(VIEW));
	assert_eq!(txn.cursor, 3);
	assert_eq!(stored(&txn, VIEW, 9), None);
	assert_eq!(stored(&txn, VIEW, 1), Some(Value::Int64(60)));
}

#[test]
fn a_second_run_without_new_entries_writes_and_emits_nothing() {
	let mut txn = memory_txn(vec![table_into_view(1), view_into_downstream(2)]);
	txn.entries.push(table_entry(Diff::insert(rows(&[(1, 70)]))));
	run_all(&mut txn);
	let rows_before = txn.rows.clone();
	let emitted_before = txn.emitted.len();
	let entries_before = txn.entries.len();

	run_all(&mut txn);

	assert_eq!(txn.rows, rows_before);
	assert_eq!(txn.emitted.len(), emitted_before);
	assert_eq!(txn.entries.len(), entries_before);
	assert_eq!(txn.cursor, entries_before);
}

#[test]
fn entries_of_an_object_no_flow_reads_are_skipped_without_error() {
	let mut txn = memory_txn(vec![table_into_view(1)]);
	txn.entries.push((ObjectId::table(TableId::persistent(99)), Diff::insert(rows(&[(1, 70)]))));

	run_all(&mut txn);

	assert!(txn.rows.is_empty());
	assert!(txn.emitted.is_empty());
	assert_eq!(txn.cursor, 1);
}

#[test]
fn a_large_insert_reaches_the_sink_in_calls_of_at_most_ten_thousand_rows() {
	// Every row must arrive once and in order, although no call may carry more than the limit.
	let mut txn = memory_txn(vec![table_into_view(1)]);
	let input: Vec<(u64, i64)> = (1..=25_000).map(|row| (row, 60)).collect();
	txn.entries.push(table_entry(Diff::insert(rows(&input))));

	run_all(&mut txn);

	let emitted: Vec<Vec<RowNumber>> = emitted_to(&txn, VIEW).into_iter().map(row_numbers).collect();
	assert_eq!(emitted.iter().map(Vec::len).collect::<Vec<_>>(), vec![10_000, 10_000, 5_000]);
	assert_eq!(emitted.concat(), (1..=25_000).map(RowNumber).collect::<Vec<_>>());
	assert_eq!(txn.rows.len(), 25_000);
}

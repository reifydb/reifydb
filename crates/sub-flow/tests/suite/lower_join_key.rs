// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion, JoinType},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, ChangeOrigin, Diff},
	},
	operator_with::Emit,
	value::rows::typed_column,
};
use reifydb_flow::context::FlowContext;
use reifydb_flow_async::operator::{
	HostOperator,
	host::TxnHostContext,
	join::operator::{JoinOperator, JoinSideConfig},
};
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_rql_expression::{
	Expression,
	constant::AccessObjectExpression,
	identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_test_harness::{engine::TestEngine, operator::transaction::FlowTxn};
use reifydb_testing_flow::rows::{layout_of, rows_of};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		datetime::DateTime,
		system_columns::SystemColumn,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

const LEFT_OPERATOR: OperatorId = OperatorId(1);
const RIGHT_OPERATOR: OperatorId = OperatorId(2);
const JOIN_OPERATOR: OperatorId = OperatorId(3);

fn left_columns() -> Vec<(&'static str, TypeSpec)> {
	vec![("lid", TypeSpec::bare(ValueType::Int64)), ("a", TypeSpec::optional(ValueType::Int32))]
}

fn right_columns() -> Vec<(&'static str, TypeSpec)> {
	vec![("rid", TypeSpec::bare(ValueType::Int64)), ("flag", TypeSpec::bare(ValueType::Bool))]
}

fn schema(spec: &[(&str, TypeSpec)]) -> RowLayout {
	RowLayout::overlay(spec.iter().map(|(name, ty)| {
		let (field_type, _) = typed_column(
			Some(ty.clone()),
			Vec::new(),
			&|| Fragment::internal("none"),
			|row, expected, found| {
				panic!("{name} row {row} holds a {found} value, the column is {expected}")
			},
		)
		.unwrap();
		(name.to_string(), field_type)
	}))
	.unwrap()
}

fn side_layout(spec: &[(&str, TypeSpec)]) -> RowLayout {
	let mut columns: Vec<(&str, TypeSpec)> = spec.to_vec();
	columns.extend([
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	]);
	layout_of(&columns)
}

fn row(spec: &[(&str, TypeSpec)], number: u64, values: Vec<Value>) -> Vec<Row> {
	let at = DateTime::from_millis(1_000_000 + i64::try_from(number).expect("row number fits in i64 millis"));
	let mut cells: Vec<(&str, Value)> = spec.iter().map(|(name, _)| *name).zip(values).collect();
	cells.extend([
		(SystemColumn::RowNumbers.name(), Value::Uint64(number)),
		(SystemColumn::CreatedAt.name(), Value::DateTime(at)),
		(SystemColumn::UpdatedAt.name(), Value::DateTime(at)),
		(SystemColumn::Time.name(), Value::DateTime(at)),
	]);
	rows_of(&side_layout(spec), vec![cells])
}

fn insert(columns: Vec<Row>, origin: OperatorId) -> Change {
	let mut diff = Diff::insert(columns);
	diff.set_origin(Some(ChangeOrigin::Flow(origin)));
	Change::from_flow(LEFT_OPERATOR, ChangeVersion::from(CommitVersion(1)), vec![diff], DateTime::default())
}

fn join(engine: &TestEngine, left_key: Vec<Expression>, right_key: Vec<Expression>) -> JoinOperator {
	JoinOperator::new(
		JoinSideConfig {
			operator: LEFT_OPERATOR,
			exprs: left_key,
			layout: schema(&left_columns()),
		},
		JoinSideConfig {
			operator: RIGHT_OPERATOR,
			exprs: right_key,
			layout: schema(&right_columns()),
		},
		JOIN_OPERATOR,
		JoinType::Inner,
		None,
		engine.executor().routines.clone(),
		engine.executor().runtime_context.clone(),
		Emit::On,
		false,
		None,
		None,
		None,
		Arc::new(FlowContext::default()),
	)
	.expect("the join operator must build")
	.with_input_layouts(Some(side_layout(&left_columns())), Some(side_layout(&right_columns())))
}

fn joined_rows(engine: &TestEngine, operator: &mut JoinOperator) -> usize {
	let mut txn = engine.flow_txn().deferred();
	operator.apply(
		&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
		insert(row(&right_columns(), 100, vec![Value::Int64(100), Value::Bool(true)]), RIGHT_OPERATOR),
	)
	.expect("the right row is stored");
	let joined = operator
		.apply(
			&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
			insert(row(&left_columns(), 1, vec![Value::Int64(1), Value::Int32(5)]), LEFT_OPERATOR),
		)
		.expect("the left row is keyed without error");
	joined.diffs
		.iter()
		.map(|diff| match diff {
			Diff::Insert {
				post,
				..
			} => post.len(),
			other => panic!("an inner join over inserts must emit only inserts, got {other:?}"),
		})
		.sum()
}

#[test]
fn a_computed_join_key_takes_the_lowered_path() {
	// A computed join key must answer between per row over a nullable column, or a none row fails the join.
	let engine = TestEngine::new();
	let mut operator =
		join(&engine, parse_expression("a between 2 and 10").unwrap(), parse_expression("flag").unwrap());

	assert_eq!(joined_rows(&engine, &mut operator), 1);
}

#[test]
fn a_missing_right_key_column_joins_as_none() {
	// A key naming a column the side lacks must read as none and match nothing, never raise.
	let engine = TestEngine::new();
	let missing = Expression::AccessSource(AccessObjectExpression {
		column: ColumnIdentifier {
			object: ColumnObject::Alias(Fragment::internal("other")),
			name: Fragment::internal("missing"),
		},
	});
	let mut operator = join(&engine, parse_expression("a").unwrap(), vec![missing]);

	assert_eq!(joined_rows(&engine, &mut operator), 0);
}

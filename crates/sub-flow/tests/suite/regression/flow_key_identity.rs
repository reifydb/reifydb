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
	distinct::operator::DistinctOperator,
	host::TxnHostContext,
	join::operator::{JoinOperator, JoinSideConfig},
};
use reifydb_rql::expression::parse_expression;
use reifydb_test_harness::{engine::TestEngine, operator::transaction::FlowTxn};
use reifydb_testing_flow::rows::{layout_of, rows_of};
use reifydb_value::fragment::Fragment;
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	digest::Digest,
	system_columns::SystemColumn,
	value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
};

const DISTINCT_OPERATOR: OperatorId = OperatorId(10);
const LEFT_OPERATOR: OperatorId = OperatorId(21);
const RIGHT_OPERATOR: OperatorId = OperatorId(22);
const JOIN_OPERATOR: OperatorId = OperatorId(23);

fn columns(user: &[(&str, TypeSpec)], rows: Vec<Vec<Value>>) -> (RowLayout, Vec<Row>) {
	let at = DateTime::from_millis(1_000_000);
	let mut spec: Vec<(&str, TypeSpec)> = user.to_vec();
	spec.extend([
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	]);
	let cells = rows
		.into_iter()
		.zip(1u64..)
		.map(|(values, number)| {
			let mut cells: Vec<(&str, Value)> = user.iter().map(|(name, _)| *name).zip(values).collect();
			cells.extend([
				(SystemColumn::RowNumbers.name(), Value::Uint64(number)),
				(SystemColumn::CreatedAt.name(), Value::DateTime(at)),
				(SystemColumn::UpdatedAt.name(), Value::DateTime(at)),
				(SystemColumn::Time.name(), Value::DateTime(at)),
			]);
			cells
		})
		.collect();
	let layout = layout_of(&spec);
	let rows = rows_of(&layout, cells);
	(layout, rows)
}

fn digest_type() -> ValueType {
	ValueType::Digest {
		inner: Box::new(ValueType::Float64),
		accuracy: 10_000,
	}
}

fn digest_value(values: &[f64]) -> Value {
	let mut digest = Digest::new(ValueType::Float64, 10_000).unwrap();
	for value in values {
		digest.add_value(&Value::float64(*value)).unwrap();
	}
	Value::Digest(Box::new(digest))
}

fn digest_buffer(name: &str, rows: &[&[f64]]) -> (String, FieldType) {
	let (field_type, _) = typed_column(
		Some(TypeSpec::bare(digest_type())),
		rows.iter().map(|values| digest_value(values)).collect(), &|| Fragment::internal("none"),
		|row, expected, found| panic!("{name} row {row} holds a {found} value, the column is {expected}"),
	)
	.unwrap();
	(name.to_string(), field_type)
}

fn change(origin: OperatorId, diffs: Vec<Diff>) -> Change {
	let diffs: Vec<Diff> = diffs
		.into_iter()
		.map(|mut diff| {
			diff.set_origin(Some(ChangeOrigin::Flow(origin)));
			diff
		})
		.collect();
	Change::from_flow(origin, ChangeVersion::from(CommitVersion(1)), diffs, DateTime::default())
}

fn distinct(engine: &TestEngine, layout: &RowLayout) -> DistinctOperator {
	DistinctOperator::new(
		Some(layout.clone()),
		DISTINCT_OPERATOR,
		Vec::new(),
		engine.executor().routines.clone(),
		engine.executor().runtime_context.clone(),
		Arc::new(FlowContext::default()),
	)
	.expect("the distinct operator must build")
}

fn inserted_rows(output: &Change) -> usize {
	output.diffs
		.iter()
		.map(|diff| match diff {
			Diff::Insert {
				post,
				..
			} => post.len(),
			_ => 0,
		})
		.sum()
}

fn join(engine: &TestEngine, left_schema: RowLayout, right_schema: RowLayout) -> JoinOperator {
	JoinOperator::new(
		JoinSideConfig {
			operator: LEFT_OPERATOR,
			exprs: parse_expression("k").expect("left key parses"),
			layout: left_schema,
		},
		JoinSideConfig {
			operator: RIGHT_OPERATOR,
			exprs: parse_expression("k").expect("right key parses"),
			layout: right_schema,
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
}

#[test]
fn flow_distinct_keeps_rows_whose_text_only_matches_when_concatenated() {
	// Joining rendered values without a boundary makes ("ab", "c") and ("a", "bc") one row.
	let engine = TestEngine::new();
	let (layout, input) = columns(
		&[("x", TypeSpec::bare(ValueType::Utf8)), ("y", TypeSpec::bare(ValueType::Utf8))],
		vec![
			vec![Value::Utf8("ab".to_string()), Value::Utf8("c".to_string())],
			vec![Value::Utf8("a".to_string()), Value::Utf8("bc".to_string())],
		],
	);
	let mut operator = distinct(&engine, &layout);
	let mut txn = engine.flow_txn().deferred();

	let output = operator
		.apply(
			&mut TxnHostContext::new(&mut txn, DISTINCT_OPERATOR),
			change(LEFT_OPERATOR, vec![Diff::insert(input)]),
		)
		.expect("distinct applies");

	assert_eq!(inserted_rows(&output), 2, "two different rows must both survive distinct: {:?}", output.diffs);
}

#[test]
fn flow_distinct_keeps_a_none_apart_from_the_text_none() {
	// A missing value and the four letters "none" render alike but are different values.
	let engine = TestEngine::new();
	let (layout, input) = columns(
		&[("x", TypeSpec::optional(ValueType::Utf8))],
		vec![
			vec![Value::None {
				inner: ValueType::Utf8,
			}],
			vec![Value::Utf8("none".to_string())],
		],
	);
	let mut operator = distinct(&engine, &layout);
	let mut txn = engine.flow_txn().deferred();

	let output = operator
		.apply(
			&mut TxnHostContext::new(&mut txn, DISTINCT_OPERATOR),
			change(LEFT_OPERATOR, vec![Diff::insert(input)]),
		)
		.expect("distinct applies");

	assert_eq!(inserted_rows(&output), 2, "none and \"none\" must both survive distinct: {:?}", output.diffs);
}

#[test]
fn flow_distinct_on_a_digest_column_is_an_error() {
	// Two digests with equal counts render alike, so keying on the rendering merges different distributions.
	let engine = TestEngine::new();
	let (layout, input) = columns(
		&[("d", TypeSpec::bare(digest_type()))],
		vec![vec![digest_value(&[1.0, 2.0])], vec![digest_value(&[3.0, 4.0])]],
	);
	let mut operator = distinct(&engine, &layout);
	let mut txn = engine.flow_txn().deferred();

	let result = operator.apply(
		&mut TxnHostContext::new(&mut txn, DISTINCT_OPERATOR),
		change(LEFT_OPERATOR, vec![Diff::insert(input)]),
	);

	assert!(result.is_err(), "a digest distinct key must be an error, got {:?}", result.map(|c| c.diffs));
}

#[test]
fn flow_join_on_a_digest_key_is_an_error() {
	// A digest has no key identity, so a flow join must refuse it like the batch join does.
	let engine = TestEngine::new();
	let schema = RowLayout::overlay([digest_buffer("k", &[&[1.0]])]).unwrap();
	let mut operator = join(&engine, schema.clone(), schema);
	let mut txn = engine.flow_txn().deferred();
	let (_, left) = columns(&[("k", TypeSpec::bare(digest_type()))], vec![vec![digest_value(&[1.0])]]);

	let result = operator.apply(
		&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
		change(LEFT_OPERATOR, vec![Diff::insert(left)]),
	);

	assert!(result.is_err(), "a digest join key must be an error, got {:?}", result.map(|c| c.diffs));
}

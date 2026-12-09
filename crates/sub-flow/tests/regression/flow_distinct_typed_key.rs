// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{FieldRef, SchemaRef};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion, JoinType},
	expression::Expression,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, ChangeOrigin, Diff},
	},
	operator_with::Emit,
	value::{
		batch::batch,
		column::{builder::ColumnBuilder, factory},
	},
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
use reifydb_testing_flow::rows::{layout_of, read_rows, row_values, rows_of};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		digest::Digest,
		system_columns::{SystemColumn, with_system_column},
		value_type::ValueType,
	},
};

const DISTINCT_OPERATOR: OperatorId = OperatorId(30);
const LEFT_OPERATOR: OperatorId = OperatorId(31);
const RIGHT_OPERATOR: OperatorId = OperatorId(32);
const JOIN_OPERATOR: OperatorId = OperatorId(33);

fn columns_numbered(named: Vec<(FieldRef, ArrayRef)>, numbers: &[u64]) -> RecordBatch {
	let at = DateTime::from_millis(1_000_000);
	let system = [
		(SystemColumn::RowNumbers, factory::uint64("#rownum", numbers.iter().copied()).1),
		(SystemColumn::CreatedAt, factory::datetime("#created_at", vec![at; numbers.len()]).1),
		(SystemColumn::UpdatedAt, factory::datetime("#updated_at", vec![at; numbers.len()]).1),
		(SystemColumn::Time, factory::datetime("#time", vec![at; numbers.len()]).1),
	];
	system.into_iter().fold(batch(named).expect("user columns form a batch"), |columns, (column, array)| {
		with_system_column(columns, column, array).expect("a system column attaches")
	})
}

fn columns(named: Vec<(FieldRef, ArrayRef)>) -> (RowLayout, Vec<Row>) {
	let row_count = named.first().map(|(_, array)| array.len()).unwrap_or(0) as u64;
	let numbers: Vec<u64> = (1..=row_count).collect();
	read_rows(&columns_numbered(named, &numbers))
}

fn row_batch_numbered(user: &[(&str, ValueType)], rows: Vec<Vec<Value>>, numbers: &[u64]) -> (RowLayout, Vec<Row>) {
	let at = DateTime::from_millis(1_000_000);
	let mut spec: Vec<(&str, ValueType)> = user.to_vec();
	spec.extend([
		(SystemColumn::RowNumbers.name(), ValueType::Uint64),
		(SystemColumn::CreatedAt.name(), ValueType::DateTime),
		(SystemColumn::UpdatedAt.name(), ValueType::DateTime),
		(SystemColumn::Time.name(), ValueType::DateTime),
	]);
	let cells = rows
		.into_iter()
		.zip(numbers)
		.map(|(values, number)| {
			let mut cells: Vec<(&str, Value)> = user.iter().map(|(name, _)| *name).zip(values).collect();
			cells.extend([
				(SystemColumn::RowNumbers.name(), Value::Uint64(*number)),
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

fn row_batch(user: &[(&str, ValueType)], rows: Vec<Vec<Value>>) -> (RowLayout, Vec<Row>) {
	let numbers: Vec<u64> = (1..=rows.len() as u64).collect();
	row_batch_numbered(user, rows, &numbers)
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

fn digest_buffer(name: &str, rows: &[&[f64]]) -> (FieldRef, ArrayRef) {
	let mut buffer = ColumnBuilder::with_capacity(digest_type(), rows.len());
	for values in rows {
		buffer.push_value(digest_value(values));
	}
	buffer.finish(name)
}

fn utf8(value: &str) -> Value {
	Value::Utf8(value.to_string())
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

fn keys(names: &[&str]) -> Vec<Expression> {
	names.iter().flat_map(|name| parse_expression(name).expect("distinct key parses")).collect()
}

fn distinct(engine: &TestEngine, layout: &RowLayout, expressions: Vec<Expression>) -> DistinctOperator {
	DistinctOperator::new(
		Some(layout.clone()),
		DISTINCT_OPERATOR,
		expressions,
		engine.executor().routines.clone(),
		engine.executor().runtime_context.clone(),
		Arc::new(FlowContext::default()),
	)
	.expect("the distinct operator must build")
}

fn join(engine: &TestEngine, schema: SchemaRef) -> JoinOperator {
	JoinOperator::new(
		JoinSideConfig {
			operator: LEFT_OPERATOR,
			exprs: parse_expression("k").expect("left key parses"),
			schema: schema.clone(),
		},
		JoinSideConfig {
			operator: RIGHT_OPERATOR,
			exprs: parse_expression("k").expect("right key parses"),
			schema,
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

fn apply_distinct(
	engine: &TestEngine,
	layout: &RowLayout,
	expressions: Vec<Expression>,
	diffs: Vec<Vec<Diff>>,
) -> Result<Vec<Change>, ValueError> {
	let mut operator = distinct(engine, layout, expressions);
	let mut txn = engine.flow_txn().deferred();
	let mut outputs = Vec::new();
	for batch in diffs {
		outputs.push(operator
			.apply(&mut TxnHostContext::new(&mut txn, DISTINCT_OPERATOR), change(LEFT_OPERATOR, batch))?);
	}
	Ok(outputs)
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

fn error_code<T: Debug>(result: Result<T, ValueError>) -> String {
	match result {
		Ok(value) => panic!("expected an error, got {value:?}"),
		Err(err) => err.diagnostic().code,
	}
}

#[test]
fn flow_distinct_on_named_columns_keeps_rows_whose_text_only_matches_when_concatenated() {
	// The named-key path evaluates its own key columns, so it must keep the value boundary too.
	let engine = TestEngine::new();
	let (layout, input) = row_batch(
		&[("x", ValueType::Utf8), ("y", ValueType::Utf8)],
		vec![vec![utf8("ab"), utf8("c")], vec![utf8("a"), utf8("bc")]],
	);

	let outputs =
		apply_distinct(&engine, &layout, keys(&["x", "y"]), vec![vec![Diff::insert(input)]]).expect("applies");

	assert_eq!(inserted_rows(&outputs[0]), 2, "two different rows must both survive: {:?}", outputs[0].diffs);
}

#[test]
fn flow_distinct_keeps_int_rows_whose_digits_only_match_when_concatenated() {
	// (1, 23) and (12, 3) render to the same digits once joined, but are different rows.
	let engine = TestEngine::new();
	let (layout, input) = row_batch(
		&[("a", ValueType::Int32), ("b", ValueType::Int32)],
		vec![vec![Value::Int32(1), Value::Int32(23)], vec![Value::Int32(12), Value::Int32(3)]],
	);

	let outputs = apply_distinct(&engine, &layout, Vec::new(), vec![vec![Diff::insert(input)]]).expect("applies");

	assert_eq!(inserted_rows(&outputs[0]), 2, "two different rows must both survive: {:?}", outputs[0].diffs);
}

#[test]
fn flow_distinct_retracting_one_of_two_text_colliding_rows_removes_exactly_that_row() {
	// Sharing one entry turns the retraction into an update that swaps in the other row instead of a remove.
	let engine = TestEngine::new();
	let (layout, both) = row_batch(
		&[("x", ValueType::Utf8), ("y", ValueType::Utf8)],
		vec![vec![utf8("ab"), utf8("c")], vec![utf8("a"), utf8("bc")]],
	);
	let (_, second) = row_batch_numbered(
		&[("x", ValueType::Utf8), ("y", ValueType::Utf8)],
		vec![vec![utf8("a"), utf8("bc")]],
		&[2],
	);

	let outputs = apply_distinct(
		&engine,
		&layout,
		Vec::new(),
		vec![vec![Diff::insert(both)], vec![Diff::remove(second)]],
	)
	.expect("applies");

	let retraction = &outputs[1].diffs;
	assert_eq!(retraction.len(), 1, "exactly one diff for one retracted row: {retraction:?}");
	let Diff::Remove {
		pre,
		..
	} = &retraction[0]
	else {
		panic!("retracting the only row under its key must remove it: {retraction:?}");
	};
	let output_layout = HostOperator::output_layout(&distinct(&engine, &layout, Vec::new()))
		.expect("the distinct builds its output layout")
		.expect("the distinct declares an output layout");
	assert_eq!(row_values(&output_layout, pre, "x")[0].clone(), Value::Utf8("a".to_string()), "wrong row removed");
}

#[test]
fn flow_distinct_merges_two_nones_into_one_row_like_group_by() {
	// Two missing values are the same key, as they are one group in `by`; splitting them duplicates the row.
	let engine = TestEngine::new();
	let (layout, input) = columns(vec![factory::none_typed("x", ValueType::Utf8, 2)]);

	let outputs = apply_distinct(&engine, &layout, Vec::new(), vec![vec![Diff::insert(input)]]).expect("applies");

	assert_eq!(inserted_rows(&outputs[0]), 1, "two nones are one distinct row: {:?}", outputs[0].diffs);
}

#[test]
fn flow_distinct_on_a_tuple_column_is_an_error_not_a_panic() {
	// The typed key encoding has no form for an any value, so reaching it would panic the flow.
	let engine = TestEngine::new();
	let tuples = factory::any(
		"t",
		vec![
			Value::Tuple(vec![Value::Utf8("ab".to_string()), Value::Utf8("c".to_string())]),
			Value::Tuple(vec![Value::Utf8("a".to_string()), Value::Utf8("bc".to_string())]),
		],
	);
	let (layout, input) = columns(vec![tuples]);

	let code = error_code(apply_distinct(&engine, &layout, Vec::new(), vec![vec![Diff::insert(input)]]));

	assert_eq!(code, "DISTINCT_001");
}

#[test]
fn flow_distinct_on_a_digest_column_reports_the_batch_code() {
	// Flow must refuse a digest key with the same code as the batch distinct, on both key paths.
	let engine = TestEngine::new();
	let (layout, all_columns) = row_batch(
		&[("d", digest_type())],
		vec![vec![digest_value(&[1.0, 2.0])], vec![digest_value(&[3.0, 4.0])]],
	);
	let named = all_columns.clone();

	let all_code = error_code(apply_distinct(&engine, &layout, Vec::new(), vec![vec![Diff::insert(all_columns)]]));
	let named_code = error_code(apply_distinct(&engine, &layout, keys(&["d"]), vec![vec![Diff::insert(named)]]));

	assert_eq!(all_code, "DISTINCT_001");
	assert_eq!(named_code, "DISTINCT_001");
}

#[test]
fn flow_join_on_a_digest_key_reports_the_batch_code_on_either_side() {
	// A right-side arrival hashes its key through the same path, so it must refuse a digest too.
	let engine = TestEngine::new();
	let schema = batch(vec![digest_buffer("k", &[&[1.0]])]).expect("the key column forms a batch").schema();

	for origin in [LEFT_OPERATOR, RIGHT_OPERATOR] {
		let mut operator = join(&engine, schema.clone());
		let mut txn = engine.flow_txn().deferred();
		let (_, rows) = row_batch(&[("k", digest_type())], vec![vec![digest_value(&[1.0])]]);

		let result = operator.apply(
			&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
			change(origin, vec![Diff::insert(rows)]),
		);

		assert_eq!(error_code(result.map(|c| c.diffs)), "JOIN_001", "origin {origin:?}");
	}
}

#[test]
fn flow_join_on_an_all_none_digest_key_is_an_error_like_the_batch_join() {
	// Batch refuses the key by its type, so a digest column holding only nones must not join silently in flow.
	let engine = TestEngine::new();
	let ty = ValueType::Digest {
		inner: Box::new(ValueType::Float64),
		accuracy: 10_000,
	};
	let schema =
		batch(vec![factory::none_typed("k", ty.clone(), 1)]).expect("the key column forms a batch").schema();
	let mut operator = join(&engine, schema.clone());
	let mut txn = engine.flow_txn().deferred();

	let result = operator.apply(
		&mut TxnHostContext::new(&mut txn, JOIN_OPERATOR),
		change(LEFT_OPERATOR, vec![Diff::insert(columns(vec![factory::none_typed("k", ty, 1)]).1)]),
	);

	assert_eq!(error_code(result.map(|c| c.diffs)), "JOIN_001");
}

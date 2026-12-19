// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, ChangeOrigin, Diff},
	},
	value::rows::{typed_column, typed_rows},
};
use reifydb_flow_async::operator::{HostOperator, aggregation::operator::AggregateOperator, host::TxnHostContext};
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_test_harness::{engine::TestEngine, operator::transaction::FlowTxn};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		datetime::DateTime,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

const SOURCE_OPERATOR: OperatorId = OperatorId(61);
const AGGREGATE_OPERATOR: OperatorId = OperatorId(62);

fn keyed_by(key: (String, FieldType, Vec<Value>)) -> (RowLayout, Change) {
	let at = DateTime::from_millis(1_000_000);
	let (layout, rows) =
		stamped(vec![column("k", ValueType::Int32, vec![Value::Int32(1), Value::Int32(2)]), key], &[1, 2], at);
	let mut diff = Diff::insert(rows);
	diff.set_origin(Some(ChangeOrigin::Flow(SOURCE_OPERATOR)));
	(layout, Change::from_flow(SOURCE_OPERATOR, ChangeVersion::from(CommitVersion(1)), vec![diff], at))
}

fn unkeyable_keys() -> Vec<(&'static str, (String, FieldType, Vec<Value>))> {
	vec![
		("an any", any("l", vec![Value::Int32(1), Value::Utf8("one".to_string())])),
		(
			"a list",
			any(
				"l",
				vec![
					Value::list_literal(vec![Value::Int32(1), Value::Int32(2)]),
					Value::list_literal(vec![Value::Int32(3)]),
				],
			),
		),
		(
			"a record",
			any(
				"l",
				vec![
					Value::record_literal(vec![("x".to_string(), Value::Int32(1))]),
					Value::record_literal(vec![("x".to_string(), Value::Int32(2))]),
				],
			),
		),
		(
			"a tuple",
			any(
				"l",
				vec![
					Value::tuple_literal(vec![Value::Int32(1), Value::Int32(2)]),
					Value::tuple_literal(vec![Value::Int32(3), Value::Int32(4)]),
				],
			),
		),
	]
}

#[test]
fn flow_aggregate_by_an_any_list_record_or_tuple_column_is_an_error_like_the_batch_group_by() {
	// Batch refuses these keys with AGGREGATE_008, so a view must not build groups batch never would.
	let mut failures = Vec::new();
	for (kind, key) in unkeyable_keys() {
		let engine = TestEngine::new();
		let (layout, change) = keyed_by(key);
		let mut operator = AggregateOperator::new(
			None,
			AGGREGATE_OPERATOR,
			parse_expression("l").expect("group key parses"),
			parse_expression("n: math::count(k)").expect("aggregation parses"),
			engine.executor().routines.clone(),
			engine.executor().runtime_context.clone(),
		)
		.expect("the aggregate operator must build")
		.with_input_layout(Some(layout));
		let mut txn = engine.flow_txn().deferred();

		let result = operator.apply(&mut TxnHostContext::new(&mut txn, AGGREGATE_OPERATOR), change);

		match result {
			Ok(output) => failures.push(format!("{kind} key built groups: {:?}", output.diffs)),
			Err(err) => {
				let diagnostic = err.diagnostic();
				if diagnostic.code != "AGGREGATE_008" || diagnostic.fragment.text() != "l" {
					failures.push(format!(
						"{kind} key refused with {} on '{}'",
						diagnostic.code,
						diagnostic.fragment.text()
					));
				}
			}
		}
	}

	assert!(failures.is_empty(), "{failures:#?}");
}

fn column(name: &str, value_type: ValueType, values: Vec<Value>) -> (String, FieldType, Vec<Value>) {
	let (field_type, values) = typed_column(
		Some(TypeSpec::bare(value_type)),
		values,
		&|| Fragment::internal("none"),
		|row, expected, found| panic!("{name} row {row} holds a {found} value, the column is {expected}"),
	)
	.unwrap();
	(name.to_string(), field_type, values)
}

fn any(name: &str, values: Vec<Value>) -> (String, FieldType, Vec<Value>) {
	column(name, ValueType::Any, values.into_iter().map(|value| Value::Any(Box::new(value))).collect())
}

fn stamped(user: Vec<(String, FieldType, Vec<Value>)>, numbers: &[u64], at: DateTime) -> (RowLayout, Vec<Row>) {
	let stamps = vec![Value::DateTime(at); numbers.len()];
	let mut columns = user;
	columns.push(column(
		SystemColumn::RowNumbers.name(),
		ValueType::Uint64,
		numbers.iter().map(|number| Value::Uint64(*number)).collect(),
	));
	columns.push(column(SystemColumn::CreatedAt.name(), ValueType::DateTime, stamps.clone()));
	columns.push(column(SystemColumn::UpdatedAt.name(), ValueType::DateTime, stamps.clone()));
	columns.push(column(SystemColumn::Time.name(), ValueType::DateTime, stamps));
	typed_rows(columns).expect("user and system columns form rows")
}

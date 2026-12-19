// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion, OnEmpty, WindowKind, WindowSize},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, ChangeOrigin, Diff},
	},
	value::rows::{typed_column, typed_rows},
};
use reifydb_flow::context::FlowContext;
use reifydb_flow_async::operator::{
	HostOperator, OperatorOutput,
	aggregation::operator::AggregateOperator,
	host::TxnHostContext,
	window::operator::{WindowConfig, WindowOperator},
};
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_test_harness::{engine::TestEngine, operator::transaction::FlowTxn};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		datetime::DateTime,
		digest::Digest,
		duration::Duration,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

const SOURCE_OPERATOR: OperatorId = OperatorId(51);
const SUBJECT: OperatorId = OperatorId(52);

fn digest_type() -> ValueType {
	ValueType::digest(ValueType::Float64, 10_000)
}

fn filled_key() -> (String, FieldType, Vec<Value>) {
	let mut digests = Vec::new();
	for values in [[1.0, 2.0], [3.0, 4.0]] {
		let mut digest = Digest::new(ValueType::Float64, 10_000).unwrap();
		for value in values {
			digest.add_value(&Value::float64(value)).unwrap();
		}
		digests.push(Value::Digest(Box::new(digest)));
	}
	column("d", TypeSpec::bare(digest_type()), digests)
}

fn all_none_key() -> (String, FieldType, Vec<Value>) {
	column("d", TypeSpec::optional(digest_type()), vec![Value::none(), Value::none()])
}

fn keyed_by(key: (String, FieldType, Vec<Value>)) -> (RowLayout, Change) {
	let at = DateTime::from_millis(1_000_000);
	let (layout, rows) = stamped(
		vec![column("k", TypeSpec::bare(ValueType::Int32), vec![Value::Int32(1), Value::Int32(2)]), key],
		&[1, 2],
		at,
	);
	let mut diff = Diff::insert(rows);
	diff.set_origin(Some(ChangeOrigin::Flow(SOURCE_OPERATOR)));
	(layout, Change::from_flow(SOURCE_OPERATOR, ChangeVersion::from(CommitVersion(1)), vec![diff], at))
}

fn apply(engine: &TestEngine, operator: &mut dyn HostOperator, change: Change) -> Result<OperatorOutput, ValueError> {
	let mut txn = engine.flow_txn().deferred();
	operator.apply(&mut TxnHostContext::new(&mut txn, SUBJECT), change)
}

fn refusal(result: Result<OperatorOutput, ValueError>) -> Option<String> {
	match result {
		Ok(output) => Some(format!("built groups from a digest key: {:?}", output.diffs)),
		Err(err) => {
			let diagnostic = err.diagnostic();
			if diagnostic.code == "AGGREGATE_008" && diagnostic.fragment.text() == "d" {
				None
			} else {
				Some(format!("refused with {} on '{}'", diagnostic.code, diagnostic.fragment.text()))
			}
		}
	}
}

fn window(engine: &TestEngine, kind: WindowKind) -> WindowOperator {
	WindowOperator::new(WindowConfig {
		parent_layout: None,
		operator: SUBJECT,
		kind,
		group_by: parse_expression("d").expect("group key parses"),
		aggregations: parse_expression("n: math::count(k)").expect("aggregation parses"),
		runtime_context: engine.executor().runtime_context.clone(),
		routines: engine.executor().routines.clone(),
		drop: None,
		immutable: None,
		ctx: Arc::new(FlowContext::default()),
	})
	.expect("the window operator must build")
}

fn window_kinds() -> Vec<(&'static str, WindowKind)> {
	let minute = Duration::from_seconds(60).unwrap();
	vec![
		(
			"tumbling over time",
			WindowKind::Tumbling {
				size: WindowSize::Duration(minute),
			},
		),
		(
			"sliding",
			WindowKind::Sliding {
				size: WindowSize::Duration(minute),
				slide: WindowSize::Duration(Duration::from_seconds(20).unwrap()),
			},
		),
		(
			"rolling over time",
			WindowKind::Rolling {
				size: WindowSize::Duration(minute),
				lag: None,
				pane: None,
				on_empty: OnEmpty::Remove,
			},
		),
		(
			"session",
			WindowKind::Session {
				gap: minute,
			},
		),
	]
}

#[test]
fn a_flow_aggregate_by_an_all_none_digest_column_is_an_error_like_the_batch_group_by() {
	// A digest key column holding only none still has a digest type, so it must be refused before any group forms.
	let engine = TestEngine::new();
	let (layout, change) = keyed_by(all_none_key());
	let mut operator = AggregateOperator::new(
		None,
		SUBJECT,
		parse_expression("d").expect("group key parses"),
		parse_expression("n: math::count(k)").expect("aggregation parses"),
		engine.executor().routines.clone(),
		engine.executor().runtime_context.clone(),
	)
	.expect("the aggregate operator must build")
	.with_input_layout(Some(layout));

	let result = apply(&engine, &mut operator, change);

	assert_eq!(refusal(result), None);
}

#[test]
fn a_flow_window_by_a_digest_column_is_an_error_like_the_batch_group_by_in_every_window_kind() {
	// Each window kind groups on its own apply path, so any one of them could still group by a digest.
	let mut failures = Vec::new();
	for (name, kind) in window_kinds() {
		for (key_name, key) in [("a digest", filled_key()), ("an all-none Option(digest)", all_none_key())] {
			let engine = TestEngine::new();
			let (layout, change) = keyed_by(key);
			let mut operator = window(&engine, kind.clone()).with_input_layout(Some(layout));
			if let Some(failure) = refusal(apply(&engine, &mut operator, change)) {
				failures.push(format!("{name} window by {key_name} key {failure}"));
			}
		}
	}

	assert!(failures.is_empty(), "{failures:#?}");
}

fn column(name: &str, value_type: TypeSpec, values: Vec<Value>) -> (String, FieldType, Vec<Value>) {
	let (field_type, values) =
		typed_column(Some(value_type), values, &|| Fragment::internal("none"), |row, expected, found| {
			panic!("{name} row {row} holds a {found} value, the column is {expected}")
		})
		.unwrap();
	(name.to_string(), field_type, values)
}

fn stamped(user: Vec<(String, FieldType, Vec<Value>)>, numbers: &[u64], at: DateTime) -> (RowLayout, Vec<Row>) {
	let stamps = vec![Value::DateTime(at); numbers.len()];
	let mut columns = user;
	columns.push(column(
		SystemColumn::RowNumbers.name(),
		TypeSpec::bare(ValueType::Uint64),
		numbers.iter().map(|number| Value::Uint64(*number)).collect(),
	));
	columns.push(column(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime), stamps.clone()));
	columns.push(column(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime), stamps.clone()));
	columns.push(column(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime), stamps));
	typed_rows(columns).expect("user and system columns form rows")
}

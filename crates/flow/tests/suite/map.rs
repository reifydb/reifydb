// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_flow::{context::FlowContext, operator::map::MapOperator};
use reifydb_model::{
	common::CommitVersion,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_runtime::context::{RuntimeContext, clock::Clock, spawner::Spawner};
use reifydb_testing::{
	engine::TestEngine,
	flow::rows::{layout_of, row_values, rows_of},
};
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	dictionary::DictionaryId,
	system_columns::SystemColumn,
	value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
};

use crate::common::NoDictionaries;

fn map(layout: &RowLayout, expressions: &[&str]) -> MapOperator {
	MapOperator::new(
		Some(layout.user_layout().unwrap()),
		OperatorId(1),
		expressions.iter().flat_map(|expression| parse_expression(expression).unwrap()).collect(),
		Routines::empty(),
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
		Arc::new(FlowContext::default()),
	)
	.unwrap()
}

fn insert(rows: Vec<Row>) -> Change {
	Change::from_flow(
		OperatorId(0),
		CommitVersion(1).into(),
		vec![Diff::insert(rows)],
		DateTime::from_epoch_millis(0).unwrap(),
	)
}

fn output(operator: &MapOperator) -> RowLayout {
	operator.output_layout().unwrap().expect("a map always has an output layout")
}

fn inserted(layout: &RowLayout, change: &Change, column: &str) -> Vec<String> {
	change.diffs
		.iter()
		.flat_map(|diff| match diff {
			Diff::Insert {
				post,
				..
			} => row_values(layout, post, column).iter().map(Value::to_string).collect::<Vec<_>>(),
			_ => panic!("a map over inserts must emit only inserts"),
		})
		.collect()
}

#[test]
fn the_flow_map_names_each_column_by_its_label() {
	// Each column must carry its label, and between must answer per row over a nullable column.
	let layout = layout_of(&[("a", TypeSpec::optional(ValueType::Int32))]);
	let rows = rows_of(
		&layout,
		vec![
			vec![("a", Value::Int32(1))],
			vec![(
				"a",
				Value::None {
					inner: ValueType::Int32,
				},
			)],
			vec![("a", Value::Int32(5))],
		],
	);

	let mut operator = map(&layout, &["a", "b: a between 2 and 10"]);
	let out = operator.apply(&mut NoDictionaries, insert(rows)).unwrap();

	assert_eq!(inserted(&output(&operator), &out, "a"), vec!["1", "none", "5"]);
	assert_eq!(inserted(&output(&operator), &out, "b"), vec!["false", "none", "true"]);
}

#[test]
fn a_type_mismatch_builds_the_map_and_fails_every_apply() {
	// The error must come back on every apply, otherwise a later batch projects through a broken map.
	let layout = layout_of(&[("a", TypeSpec::bare(ValueType::Int32))]);
	let mut operator = map(&layout, &["b: a > 'x'"]);
	let rows = rows_of(&layout, vec![vec![("a", Value::Int32(1))], vec![("a", Value::Int32(2))]]);

	let first = operator.apply(&mut NoDictionaries, insert(rows.clone())).unwrap_err();
	let second = operator.apply(&mut NoDictionaries, insert(rows)).unwrap_err();

	assert_eq!(first, second);
	assert!(first.code.starts_with("OPERATOR_02"), "{}", first.code);
}

#[test]
fn a_later_batch_with_moved_columns_reads_the_right_column() {
	// A moved column must be read by name, never by position, otherwise the wrong value comes out.
	let first_layout =
		layout_of(&[("a", TypeSpec::bare(ValueType::Int32)), ("b", TypeSpec::bare(ValueType::Int32))]);
	let mut operator = map(&first_layout, &["b: a + 1"]);
	let first = rows_of(&first_layout, vec![vec![("a", Value::Int32(2)), ("b", Value::Int32(0))]]);
	let moved_layout =
		layout_of(&[("b", TypeSpec::bare(ValueType::Int32)), ("a", TypeSpec::bare(ValueType::Int32))]);
	let mut moved_operator = map(&moved_layout, &["b: a + 1"]);
	let moved = rows_of(&moved_layout, vec![vec![("b", Value::Int32(0)), ("a", Value::Int32(5))]]);

	let out = operator.apply(&mut NoDictionaries, insert(first)).unwrap();
	assert_eq!(inserted(&output(&operator), &out, "b"), vec!["3"]);
	let out = moved_operator.apply(&mut NoDictionaries, insert(moved)).unwrap();
	assert_eq!(inserted(&output(&moved_operator), &out, "b"), vec!["6"]);
}

fn parent() -> RowLayout {
	RowLayout::overlay([
		("a".to_string(), FieldType::from(ValueType::Utf8)),
		("b".to_string(), FieldType::from(ValueType::Utf8)),
		("flag".to_string(), FieldType::from(ValueType::Bool)),
		(
			"oflag".to_string(),
			FieldType {
				value_type: ValueType::Bool,
				optional: true,
				bytes_max: None,
				dictionary_id: None,
				sumtype: None,
				none_only: false,
			},
		),
		("n".to_string(), FieldType::from(ValueType::Int32)),
	])
	.unwrap()
}

fn field_with_name<'a>(layout: &'a RowLayout, name: &str) -> Option<(&'a str, &'a FieldType)> {
	layout.columns()
		.iter()
		.find(|column| column.name == name)
		.map(|column| (column.name.as_str(), &column.field_type))
}

fn typed_map(engine: &TestEngine, expressions: &[&str]) -> MapOperator {
	MapOperator::new(
		Some(parent()),
		OperatorId(1),
		expressions.iter().flat_map(|expression| parse_expression(expression).unwrap()).collect(),
		engine.executor().routines.clone(),
		engine.executor().runtime_context.clone(),
		Arc::new(FlowContext::default()),
	)
	.unwrap()
}

fn output_type(operator: &MapOperator, name: &str) -> TypeSpec {
	let schema = operator
		.output_layout()
		.unwrap()
		.map(|layout| layout.user_layout().unwrap())
		.expect("a map always has an output schema");
	let field_type = field_with_name(&schema, name).expect("the output names the column").1;
	TypeSpec {
		value_type: field_type.value_type.clone(),
		optional: field_type.optional,
	}
}

#[test]
fn without_a_parent_layout_a_constant_keeps_its_exact_type_and_a_column_is_unknown() {
	// Typing a constant as Any without a parent layout loses the type a downstream sink checks against.
	let engine = TestEngine::new();
	let operator = MapOperator::new(
		None,
		OperatorId(1),
		["x: 1", "y: a"].iter().flat_map(|expression| parse_expression(expression).unwrap()).collect(),
		engine.executor().routines.clone(),
		engine.executor().runtime_context.clone(),
		Arc::new(FlowContext::default()),
	)
	.unwrap();
	assert_ne!(output_type(&operator, "x").value_type, ValueType::Any);
	assert_eq!(output_type(&operator, "y").value_type, ValueType::Any);
}

#[test]
fn a_plain_column_keeps_its_exact_parent_field() {
	// Existing views and sinks read a bare column's field as is, so its name, type and metadata must never change.
	let engine = TestEngine::new();
	let operator = typed_map(&engine, &["a", "oflag"]);
	let schema = operator.output_layout().unwrap().map(|layout| layout.user_layout().unwrap()).unwrap();
	let parent = parent();

	assert_eq!(field_with_name(&schema, "a").unwrap(), field_with_name(&parent, "a").unwrap());
	assert_eq!(field_with_name(&schema, "oflag").unwrap(), field_with_name(&parent, "oflag").unwrap());
}

#[test]
fn a_computed_column_reports_the_type_its_expression_produces() {
	// A computed column reported as Any fails every downstream key type check, a lookup on it never registers.
	let engine = TestEngine::new();
	let cases = [
		("k: cast(n, utf8)", ValueType::Utf8),
		("k: if flag { a } else { b }", ValueType::Utf8),
		("k: n + 1", ValueType::Int64),
		("k: n > 1", ValueType::Bool),
		("k: text::lower(a)", ValueType::Utf8),
	];
	let mut failures = Vec::new();
	for (expression, want) in cases {
		let got = output_type(&typed_map(&engine, &[expression]), "k");
		if got != TypeSpec::bare(want.clone()) {
			failures.push(format!("{expression}: got {got:?}, want {want:?}"));
		}
	}
	assert!(failures.is_empty(), "computed columns with the wrong type:\n{}", failures.join("\n"));
}

#[test]
fn an_if_with_a_none_branch_is_optional_and_an_optional_condition_is_not() {
	// A none branch must make the result optional, an optional condition never does since none takes else.
	let engine = TestEngine::new();

	assert_eq!(
		output_type(&typed_map(&engine, &["k: if flag { a } else { none }"]), "k"),
		TypeSpec::optional(ValueType::Utf8)
	);
	assert_eq!(
		output_type(&typed_map(&engine, &["k: if oflag { a } else { b }"]), "k"),
		TypeSpec::bare(ValueType::Utf8)
	);
}

#[test]
fn an_untypable_expression_stays_any() {
	// Guessing a type where none can be known would let a lookup register on a wrong type and match the wrong rows.
	let engine = TestEngine::new();
	let operator = MapOperator::new(
		None,
		OperatorId(1),
		parse_expression("k: a").unwrap(),
		engine.executor().routines.clone(),
		engine.executor().runtime_context.clone(),
		Arc::new(FlowContext::default()),
	)
	.unwrap();

	assert_eq!(output_type(&operator, "k"), TypeSpec::bare(ValueType::Any));
}

#[test]
fn a_system_column_the_map_names_is_typed_from_the_input_system_columns() {
	// A system column missing from the typing layout refuses `map { #commit_version }` at create with column not
	// found.
	let engine = TestEngine::new();
	let operator = typed_map(&engine, &["id: n", "v: #commit_version"])
		.with_input_system(vec![SystemColumn::CommitVersion]);

	assert_eq!(output_type(&operator, "v"), TypeSpec::bare(ValueType::Uint64));
}

fn dictionary_parent() -> RowLayout {
	RowLayout::overlay([(
		"sym".to_string(),
		FieldType {
			value_type: ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
			optional: false,
			bytes_max: None,
			dictionary_id: Some(DictionaryId(7)),
			sumtype: None,
			none_only: false,
		},
	)])
	.unwrap()
}

#[test]
fn a_computed_use_of_a_dictionary_id_column_is_typed_through_its_decoded_type() {
	// The evaluator compares decoded text, so typing the id itself refuses `sym < 'sol'` at create.
	let engine = TestEngine::new();
	let operator = MapOperator::new(
		Some(dictionary_parent()),
		OperatorId(1),
		["sym", "lt: sym < 'sol'", "up: text::upper(sym)"]
			.iter()
			.flat_map(|expression| parse_expression(expression).unwrap())
			.collect(),
		engine.executor().routines.clone(),
		engine.executor().runtime_context.clone(),
		Arc::new(FlowContext::default()),
	)
	.unwrap();

	assert_eq!(
		output_type(&operator, "sym"),
		TypeSpec::bare(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)))
	);
	assert_eq!(output_type(&operator, "lt"), TypeSpec::bare(ValueType::Bool));
	assert_eq!(output_type(&operator, "up"), TypeSpec::bare(ValueType::Utf8));
}

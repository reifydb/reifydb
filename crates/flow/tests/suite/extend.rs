// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_flow::{context::FlowContext, operator::extend::ExtendOperator};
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
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		dictionary::DictionaryId,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

use crate::common::NoDictionaries;

fn extend(layout: &RowLayout, expressions: &[&str]) -> Result<ExtendOperator, ValueError> {
	ExtendOperator::new(
		Some(layout.user_layout().unwrap()),
		OperatorId(1),
		expressions.iter().flat_map(|expression| parse_expression(expression).unwrap()).collect(),
		Routines::empty(),
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
		Arc::new(FlowContext::default()),
	)
}

fn insert(rows: Vec<Row>) -> Change {
	Change::from_flow(
		OperatorId(0),
		CommitVersion(1).into(),
		vec![Diff::insert(rows)],
		DateTime::from_epoch_millis(0).unwrap(),
	)
}

fn output(operator: &ExtendOperator) -> RowLayout {
	operator.output_layout().unwrap().expect("an extend over a known parent has an output layout")
}

fn inserted(layout: &RowLayout, change: &Change, column: &str) -> Vec<String> {
	change.diffs
		.iter()
		.flat_map(|diff| match diff {
			Diff::Insert {
				post,
				..
			} => row_values(layout, post, column).iter().map(Value::to_string).collect::<Vec<_>>(),
			_ => panic!("an extend over inserts must emit only inserts"),
		})
		.collect()
}

#[test]
fn the_flow_extend_keeps_the_input_and_answers_between_per_row() {
	// The input must pass through, and between must answer per row over a nullable column.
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

	let mut operator = extend(&layout, &["b: a between 2 and 10"]).unwrap();
	let out = operator.apply(&mut NoDictionaries, insert(rows)).unwrap();

	assert_eq!(inserted(&output(&operator), &out, "a"), vec!["1", "none", "5"]);
	assert_eq!(inserted(&output(&operator), &out, "b"), vec!["false", "none", "true"]);
}

#[test]
fn a_type_mismatch_builds_the_extend_and_fails_every_apply() {
	// The error must come back on every apply, otherwise a later batch extends through a broken expression.
	let layout = layout_of(&[("a", TypeSpec::bare(ValueType::Int32))]);
	let mut operator = extend(&layout, &["b: a > 'x'"]).unwrap();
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
	let mut operator = extend(&first_layout, &["c: a + 1"]).unwrap();
	let first = rows_of(&first_layout, vec![vec![("a", Value::Int32(2)), ("b", Value::Int32(0))]]);
	let moved_layout =
		layout_of(&[("b", TypeSpec::bare(ValueType::Int32)), ("a", TypeSpec::bare(ValueType::Int32))]);
	let mut moved_operator = extend(&moved_layout, &["c: a + 1"]).unwrap();
	let moved = rows_of(&moved_layout, vec![vec![("b", Value::Int32(0)), ("a", Value::Int32(5))]]);

	let out = operator.apply(&mut NoDictionaries, insert(first)).unwrap();
	assert_eq!(inserted(&output(&operator), &out, "c"), vec!["3"]);
	let out = moved_operator.apply(&mut NoDictionaries, insert(moved)).unwrap();
	assert_eq!(inserted(&output(&moved_operator), &out, "c"), vec!["6"]);
}

fn parent() -> RowLayout {
	RowLayout::overlay([
		("a".to_string(), FieldType::from(ValueType::Utf8)),
		("b".to_string(), FieldType::from(ValueType::Utf8)),
		("flag".to_string(), FieldType::from(ValueType::Bool)),
	])
	.unwrap()
}

fn field_with_name<'a>(layout: &'a RowLayout, name: &str) -> Option<(&'a str, &'a FieldType)> {
	layout.columns()
		.iter()
		.find(|column| column.name == name)
		.map(|column| (column.name.as_str(), &column.field_type))
}

fn typed_extend(engine: &TestEngine, expressions: &[&str]) -> ExtendOperator {
	ExtendOperator::new(
		Some(parent()),
		OperatorId(1),
		expressions.iter().flat_map(|expression| parse_expression(expression).unwrap()).collect(),
		engine.executor().routines.clone(),
		engine.executor().runtime_context.clone(),
		Arc::new(FlowContext::default()),
	)
	.unwrap()
}

#[test]
fn an_extend_keeps_the_parent_fields_and_types_each_computed_column() {
	// Extend shares the map typing path, a computed column left as Any fails a lookup keyed on it after an extend.
	let engine = TestEngine::new();
	let operator = typed_extend(&engine, &["c: cast(a, utf8)", "i: if flag { a } else { b }", "t: (a, b)"]);
	let schema = operator
		.output_layout()
		.unwrap()
		.map(|layout| layout.user_layout().unwrap())
		.expect("an extend always has an output schema");
	let value_type = |name: &str| {
		let field_type = field_with_name(&schema, name).unwrap().1;
		TypeSpec {
			value_type: field_type.value_type.clone(),
			optional: field_type.optional,
		}
	};
	let parent = parent();

	for name in ["a", "b", "flag"] {
		assert_eq!(
			field_with_name(&schema, name).unwrap(),
			field_with_name(&parent, name).unwrap(),
			"{name} changed"
		);
	}
	assert_eq!(value_type("c"), TypeSpec::bare(ValueType::Utf8));
	assert_eq!(value_type("i"), TypeSpec::bare(ValueType::Utf8));
	assert_eq!(
		value_type("t"),
		TypeSpec::bare(ValueType::tuple(vec![
			TypeSpec::bare(ValueType::Utf8),
			TypeSpec::bare(ValueType::Utf8)
		]))
	);
}

#[test]
fn an_extend_types_system_columns_and_dictionary_ids_like_the_rows_it_evaluates() {
	// A typing layout without system columns or decoded ids refuses a valid extend at create.
	let layout = RowLayout::overlay([
		("n".to_string(), FieldType::from(ValueType::Int32)),
		(
			"sym".to_string(),
			FieldType {
				value_type: ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
				optional: false,
				bytes_max: None,
				dictionary_id: Some(DictionaryId(7)),
				sumtype: None,
				none_only: false,
			},
		),
	])
	.unwrap();
	let operator = extend(&layout, &["v: #commit_version", "lt: sym < 'sol'"])
		.unwrap()
		.with_input_system(vec![SystemColumn::CommitVersion]);
	let output = output(&operator).user_layout().unwrap();
	let field = |name: &str| {
		output.columns()
			.iter()
			.find(|column| column.name == name)
			.map(|column| column.field_type.value_type.clone())
	};

	assert_eq!(field("sym"), Some(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8))));
	assert_eq!(field("v"), Some(ValueType::Uint64));
	assert_eq!(field("lt"), Some(ValueType::Bool));
}

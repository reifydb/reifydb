// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod common;

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::{FieldRef, Schema, SchemaRef};
use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
	value::{
		batch::batch,
		column::{factory, nulls::with_nulls},
	},
};
use reifydb_flow::{context::FlowContext, operator::extend::ExtendOperator};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql::expression::parse_expression;
use reifydb_runtime::context::{RuntimeContext, clock::Clock, spawner::Spawner};
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{
	error::ValueError,
	value::{
		column_view::ColumnView,
		datetime::DateTime,
		value_type::{
			ValueType,
			field::{FieldType, from_field, to_field},
		},
	},
};

use crate::common::NoDictionaries;

fn extend(expressions: &[&str]) -> Result<ExtendOperator, ValueError> {
	ExtendOperator::new(
		None,
		OperatorId(1),
		expressions.iter().flat_map(|expression| parse_expression(expression).unwrap()).collect(),
		Routines::empty(),
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
		Arc::new(FlowContext::default()),
	)
}

fn insert(batch: RecordBatch) -> Change {
	Change::from_flow(
		OperatorId(0),
		CommitVersion(1).into(),
		vec![Diff::insert(batch)],
		DateTime::from_epoch_millis(0).unwrap(),
	)
}

fn inserted(change: &Change, column: &str) -> Vec<String> {
	change.diffs
		.iter()
		.flat_map(|diff| match diff {
			Diff::Insert {
				post,
				..
			} => {
				let index = post.schema_ref().index_of(column).unwrap();
				let view = ColumnView::try_from((post.column(index), post.schema_ref().field(index)))
					.unwrap();
				(0..post.num_rows()).map(|row| view.as_string(row)).collect::<Vec<_>>()
			}
			_ => panic!("an extend over inserts must emit only inserts"),
		})
		.collect()
}

#[test]
fn the_flow_extend_keeps_the_input_and_answers_between_per_row() {
	// The input must pass through, and between must answer per row over a nullable column.
	let rows = batch(vec![masked(factory::int32("a", [1, 0, 5]), vec![true, false, true])]).unwrap();

	let out = extend(&["b: a between 2 and 10"]).unwrap().apply(&mut NoDictionaries, insert(rows)).unwrap();

	assert_eq!(inserted(&out, "a"), vec!["1", "none", "5"]);
	assert_eq!(inserted(&out, "b"), vec!["false", "none", "true"]);
}

#[test]
fn a_type_mismatch_builds_the_extend_and_fails_every_apply() {
	// The error must come back on every apply, otherwise a later batch extends through a broken expression.
	let mut operator = extend(&["b: a > 'x'"]).unwrap();
	let rows = batch(vec![factory::int32("a", [1, 2])]).unwrap();

	let first = operator.apply(&mut NoDictionaries, insert(rows.clone())).unwrap_err();
	let second = operator.apply(&mut NoDictionaries, insert(rows)).unwrap_err();

	assert_eq!(first, second);
	assert!(first.code.starts_with("OPERATOR_02"), "{}", first.code);
}

#[test]
fn a_later_batch_with_moved_columns_reads_the_right_column() {
	// Without lowering again the moved column is read by its old index and the wrong value comes out.
	let mut operator = extend(&["c: a + 1"]).unwrap();
	let first = batch(vec![factory::int32("a", [2]), factory::int32("b", [0])]).unwrap();
	let moved = batch(vec![factory::int32("b", [0]), factory::int32("a", [5])]).unwrap();

	assert_eq!(inserted(&operator.apply(&mut NoDictionaries, insert(first)).unwrap(), "c"), vec!["3"]);
	assert_eq!(inserted(&operator.apply(&mut NoDictionaries, insert(moved)).unwrap(), "c"), vec!["6"]);
}

fn parent() -> SchemaRef {
	Arc::new(Schema::new(vec![
		to_field("a", &FieldType::from(ValueType::Utf8)),
		to_field("b", &FieldType::from(ValueType::Utf8)),
		to_field("flag", &FieldType::from(ValueType::Bool)),
	]))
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
		.map(|layout| layout.user_schema())
		.expect("an extend always has an output schema");
	let value_type = |name: &str| from_field(schema.field_with_name(name).unwrap()).unwrap().value_type;

	for name in ["a", "b", "flag"] {
		assert_eq!(
			schema.field_with_name(name).unwrap(),
			parent().field_with_name(name).unwrap(),
			"{name} changed"
		);
	}
	assert_eq!(value_type("c"), Some(ValueType::Utf8));
	assert_eq!(value_type("i"), Some(ValueType::Utf8));
	assert_eq!(value_type("t"), Some(ValueType::Any), "an untypable column must stay Any");
}

fn masked(column: (FieldRef, ArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}

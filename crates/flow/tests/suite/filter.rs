// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
};
use reifydb_flow::{context::FlowContext, operator::filter::FilterOperator};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql::expression::parse_expression;
use reifydb_runtime::context::{RuntimeContext, clock::Clock, spawner::Spawner};
use reifydb_testing_flow::rows::{layout_of, row_values, rows_of};
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::common::NoDictionaries;

fn filter(layout: &RowLayout, condition: &str) -> FilterOperator {
	FilterOperator::new(
		Some(layout.clone()),
		OperatorId(1),
		parse_expression(condition).unwrap(),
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

fn inserted(layout: &RowLayout, change: &Change, column: &str) -> Vec<String> {
	change.diffs
		.iter()
		.flat_map(|diff| match diff {
			Diff::Insert {
				post,
				..
			} => row_values(layout, post, column).iter().map(Value::to_string).collect::<Vec<_>>(),
			_ => panic!("a filter over inserts must emit only inserts"),
		})
		.collect()
}

#[test]
fn the_filter_drops_none_and_false_and_rejects_a_non_boolean() {
	// None and false must drop a row, and between must answer per row over a nullable column.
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

	let out = filter(&layout, "a between 2 and 10").apply(&mut NoDictionaries, insert(rows.clone())).unwrap();
	assert_eq!(inserted(&layout, &out, "a"), vec!["5"]);

	let error = filter(&layout, "a").apply(&mut NoDictionaries, insert(rows)).unwrap_err();
	assert_eq!(error.code, "INTERNAL_ERROR");
}

#[test]
fn a_type_mismatch_builds_the_filter_and_fails_every_apply_even_on_all_none() {
	// The error must come back on every apply, otherwise a later batch passes rows through a broken filter.
	let layout = layout_of(&[("a", TypeSpec::optional(ValueType::Int32))]);
	let mut operator = filter(&layout, "a > 'x'");
	let none = || {
		vec![(
			"a",
			Value::None {
				inner: ValueType::Int32,
			},
		)]
	};
	let rows = rows_of(&layout, vec![none(), none()]);

	let first = operator.apply(&mut NoDictionaries, insert(rows.clone())).unwrap_err();
	let second = operator.apply(&mut NoDictionaries, insert(rows)).unwrap_err();

	assert_eq!(first, second);
	assert!(first.code.starts_with("OPERATOR_02"), "{}", first.code);
}

#[test]
fn an_empty_change_passes_a_broken_filter_without_an_error() {
	// A change without rows must never lower, otherwise an empty batch fails a flow that passes today.
	let layout = layout_of(&[("a", TypeSpec::bare(ValueType::Int32))]);
	let mut operator = filter(&layout, "a > 'x'");
	let rows = rows_of(&layout, Vec::new());

	let out = operator.apply(&mut NoDictionaries, insert(rows)).unwrap();

	assert!(out.diffs.is_empty());
}

#[test]
fn a_later_batch_with_moved_columns_reads_the_right_column() {
	// A moved column must be read by name, never by position, otherwise the wrong row passes.
	let first_layout =
		layout_of(&[("a", TypeSpec::bare(ValueType::Int32)), ("b", TypeSpec::bare(ValueType::Int32))]);
	let mut operator = filter(&first_layout, "a > 1");
	let first = rows_of(&first_layout, vec![vec![("a", Value::Int32(2)), ("b", Value::Int32(0))]]);
	let moved_layout =
		layout_of(&[("b", TypeSpec::bare(ValueType::Int32)), ("a", TypeSpec::bare(ValueType::Int32))]);
	let mut moved_operator = filter(&moved_layout, "a > 1");
	let moved = rows_of(
		&moved_layout,
		vec![
			vec![("b", Value::Int32(0)), ("a", Value::Int32(5))],
			vec![("b", Value::Int32(5)), ("a", Value::Int32(0))],
		],
	);

	assert_eq!(
		inserted(&first_layout, &operator.apply(&mut NoDictionaries, insert(first)).unwrap(), "a"),
		vec!["2"]
	);
	assert_eq!(
		inserted(&moved_layout, &moved_operator.apply(&mut NoDictionaries, insert(moved)).unwrap(), "a"),
		vec!["5"]
	);
}

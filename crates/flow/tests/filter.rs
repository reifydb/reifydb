// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod common;

use std::sync::Arc;

use arrow_array::RecordBatch;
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
use reifydb_testing_flow::rows::{batch_of, column_values, layout_of, rows_of};
use reifydb_value::value::{Value, datetime::DateTime, value_type::ValueType};

use crate::common::NoDictionaries;

fn filter(condition: &str) -> FilterOperator {
	FilterOperator::new(
		None,
		OperatorId(1),
		parse_expression(condition).unwrap(),
		Routines::empty(),
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
		Arc::new(FlowContext::default()),
	)
	.unwrap()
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
			} => column_values(post, column).iter().map(Value::to_string).collect::<Vec<_>>(),
			_ => panic!("a filter over inserts must emit only inserts"),
		})
		.collect()
}

#[test]
fn the_filter_drops_none_and_false_and_rejects_a_non_boolean() {
	// None and false must drop a row, and between must answer per row over a nullable column.
	let layout = layout_of(&[("a", ValueType::Option(Box::new(ValueType::Int32)))]);
	let rows = batch_of(
		&layout,
		&rows_of(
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
		),
	);

	let out = filter("a between 2 and 10").apply(&mut NoDictionaries, insert(rows.clone())).unwrap();
	assert_eq!(inserted(&out, "a"), vec!["5"]);

	let error = filter("a").apply(&mut NoDictionaries, insert(rows)).unwrap_err();
	assert_eq!(error.code, "INTERNAL_ERROR");
}

#[test]
fn a_type_mismatch_builds_the_filter_and_fails_every_apply_even_on_all_none() {
	// The error must come back on every apply, otherwise a later batch passes rows through a broken filter.
	let mut operator = filter("a > 'x'");
	let layout = layout_of(&[("a", ValueType::Option(Box::new(ValueType::Int32)))]);
	let none = || {
		vec![(
			"a",
			Value::None {
				inner: ValueType::Int32,
			},
		)]
	};
	let rows = batch_of(&layout, &rows_of(&layout, vec![none(), none()]));

	let first = operator.apply(&mut NoDictionaries, insert(rows.clone())).unwrap_err();
	let second = operator.apply(&mut NoDictionaries, insert(rows)).unwrap_err();

	assert_eq!(first, second);
	assert!(first.code.starts_with("OPERATOR_02"), "{}", first.code);
}

#[test]
fn an_empty_change_passes_a_broken_filter_without_an_error() {
	// A change without rows must never lower, otherwise an empty batch fails a flow that passes today.
	let mut operator = filter("a > 'x'");
	let layout = layout_of(&[("a", ValueType::Int32)]);
	let rows = batch_of(&layout, &rows_of(&layout, Vec::new()));

	let out = operator.apply(&mut NoDictionaries, insert(rows)).unwrap();

	assert!(out.diffs.is_empty());
}

#[test]
fn a_later_batch_with_moved_columns_reads_the_right_column() {
	// Without lowering again the moved column is read by its old index and the wrong row passes.
	let mut operator = filter("a > 1");
	let first_layout = layout_of(&[("a", ValueType::Int32), ("b", ValueType::Int32)]);
	let first = batch_of(
		&first_layout,
		&rows_of(&first_layout, vec![vec![("a", Value::Int32(2)), ("b", Value::Int32(0))]]),
	);
	let moved_layout = layout_of(&[("b", ValueType::Int32), ("a", ValueType::Int32)]);
	let moved = batch_of(
		&moved_layout,
		&rows_of(
			&moved_layout,
			vec![
				vec![("b", Value::Int32(0)), ("a", Value::Int32(5))],
				vec![("b", Value::Int32(5)), ("a", Value::Int32(0))],
			],
		),
	);

	assert_eq!(inserted(&operator.apply(&mut NoDictionaries, insert(first)).unwrap(), "a"), vec!["2"]);
	assert_eq!(inserted(&operator.apply(&mut NoDictionaries, insert(moved)).unwrap(), "a"), vec!["5"]);
}

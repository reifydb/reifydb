// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use arrow_array::RecordBatch;
use std::collections::BTreeMap;

use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::value::{Value, value_type::ValueType};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { g: int32, dummy: Option(int32) }");
	t.command("INSERT test::t [{ g: 1, dummy: 2 }, { g: 1, dummy: none }, { g: 2, dummy: none }]");
	t
}

fn column_values(frames: &[Frame], name: &str) -> Vec<Value> {
	assert_eq!(frames.len(), 1, "expected exactly one frame, got {}", frames.len());
	let column = frame_column(&frames[0], name).unwrap().unwrap_or_else(|| panic!("no column {name}"));
	(0..column.len()).map(|row| column.get_value(row)).collect()
}

fn by_group(frames: &[Frame], name: &str) -> BTreeMap<i32, Value> {
	column_values(frames, "g")
		.into_iter()
		.zip(column_values(frames, name))
		.map(|(group, value)| match group {
			Value::Int32(g) => (g, value),
			other => panic!("group key {other:?} is not an int32"),
		})
		.collect()
}

#[test]
fn count_over_a_column_named_dummy_counts_only_defined_values() {
	// A column name must never switch count into counting every row, nones included.
	let t = engine();

	let frames = t.query("FROM test::t | aggregate { n: math::count(dummy) } by { g }");

	assert_eq!(by_group(&frames, "n"), BTreeMap::from([(1, Value::Int64(1)), (2, Value::Int64(0))]));
}

#[test]
fn a_group_whose_values_are_all_none_still_gives_a_row() {
	// Skipping none rows when feeding the accumulator drops group 2 and fails the dictionary alignment.
	let t = engine();

	let frames = t.query("FROM test::t | aggregate { s: math::sum(dummy), m: math::max(dummy) } by { g }");

	let sums = by_group(&frames, "s");
	let maxs = by_group(&frames, "m");
	assert_eq!(sums.len(), 2, "both groups must be present, got {sums:?}");
	assert!(matches!(sums[&2], Value::None { .. }), "the sum of only nones must be none, got {:?}", sums[&2]);
	assert!(matches!(maxs[&2], Value::None { .. }), "the max of only nones must be none, got {:?}", maxs[&2]);
	assert_eq!(maxs[&1], Value::Int32(2));
}

#[test]
fn a_constant_argument_is_counted_once_per_row() {
	// A one-row constant column read without broadcasting counts one row per batch or reads past its end.
	let t = engine();

	let frames = t.query("FROM test::t | aggregate { n: math::count(1) } by { g }");

	assert_eq!(by_group(&frames, "n"), BTreeMap::from([(1, Value::Int64(2)), (2, Value::Int64(1))]));
}

#[test]
fn a_max_over_no_rows_keeps_the_input_type() {
	// With no value to look at, the accumulator must take the type from the argument column, not a float default.
	let t = engine();

	let frames = t.query("FROM test::t | filter { g == 99 } | aggregate { m: math::max(dummy) } by { g }");

	let ty = frame_column(&frames[0], "m").unwrap().unwrap_or_else(|| panic!("no column m")).get_type();
	assert_eq!(ty.inner_type(), &ValueType::Int32, "a max over no rows must keep int32, got {ty:?}");
	assert!(column_values(&frames, "m").is_empty(), "a grouped max over no rows must give no row");
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}

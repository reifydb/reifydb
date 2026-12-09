// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use reifydb_routine_abi::value_call::collect_batch;
use arrow_array::RecordBatch;
use std::collections::HashMap;

use reifydb_codec::frame::Frame;
use reifydb_engine::bulk_insert::builder::{BulkInsertBuilder, ValidationMode};
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{
	error::Diagnostic,
	params::Params,
	value::Value,
};

const TARGETS: [&str; 3] = ["s::t", "s::r", "s::x"];

const MODES: [Mode; 4] = [Mode::Named, Mode::Ordinal, Mode::UncheckedNamed, Mode::UncheckedOrdinal];

#[derive(Clone, Copy, Debug)]
enum Mode {
	Named,
	Ordinal,
	UncheckedNamed,
	UncheckedOrdinal,
}

fn engine(column_type: &str) -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE s");
	t.admin(&format!("CREATE TABLE s::t {{ k: int64, d: {column_type} }}"));
	t.admin(&format!("CREATE RINGBUFFER s::r {{ k: int64, d: {column_type} }} WITH {{ capacity: 10 }}"));
	t.admin(&format!("CREATE SERIES s::x {{ k: int64, d: {column_type} }} WITH {{ key: k }}"));
	t
}

fn rows(mode: Mode, values: &[Value]) -> Vec<Params> {
	values.iter()
		.enumerate()
		.map(|(idx, d)| {
			let k = Value::Int64(idx as i64 + 1);
			match mode {
				Mode::Named | Mode::UncheckedNamed => Params::from(HashMap::from([
					("k".to_string(), k),
					("d".to_string(), d.clone()),
				])),
				Mode::Ordinal | Mode::UncheckedOrdinal => Params::from(vec![k, d.clone()]),
			}
		})
		.collect()
}

fn execute<V: ValidationMode>(
	mut builder: BulkInsertBuilder<'_, V>,
	target: &str,
	rows: Vec<Params>,
) -> Result<(), Box<Diagnostic>> {
	match target {
		"s::r" => {
			builder.ringbuffer(target).rows(rows).done();
		}
		"s::x" => {
			builder.series(target).rows(rows).done();
		}
		_ => {
			builder.table(target).rows(rows).done();
		}
	}
	builder.execute().map(|_| ()).map_err(|e| e.0)
}

fn bulk(t: &TestEngine, target: &str, mode: Mode, values: &[Value]) -> Result<(), Box<Diagnostic>> {
	let rows = rows(mode, values);
	match mode {
		Mode::Named | Mode::Ordinal => execute(t.bulk_insert(TestEngine::identity()), target, rows),
		Mode::UncheckedNamed | Mode::UncheckedOrdinal => {
			execute(t.bulk_insert_unchecked(TestEngine::identity()), target, rows)
		}
	}
}

fn column_values(frames: &[Frame], name: &str) -> Vec<Value> {
	assert_eq!(frames.len(), 1, "expected exactly one frame, got {}", frames.len());
	let column = frame_column(&frames[0], name)
		.unwrap()
		.unwrap_or_else(|| panic!("column {name} missing from {:?}", Box::leak(Box::new(batch_from_frame(&frames[0]))).schema()));
	(0..column.len()).map(|row| column.get_value(row)).collect()
}

fn stored_by_key(t: &TestEngine, target: &str) -> Vec<Value> {
	let frames = t.query(&format!("FROM {target}"));
	let mut rows: Vec<(Value, Value)> =
		column_values(&frames, "k").into_iter().zip(column_values(&frames, "d")).collect();
	rows.sort_by_key(|(k, _)| match k {
		Value::Int64(k) => *k,
		other => panic!("k must be int64, got {other:?}"),
	});
	rows.into_iter().map(|(_, d)| d).collect()
}

fn assert_cast_error_on_row(t: &TestEngine, column_type: &str, values: &[Value], row: usize) {
	for target in TARGETS {
		for mode in MODES {
			let label = format!("{column_type} {target} {mode:?} {values:?}");
			let err = bulk(t, target, mode, values).expect_err(&label);
			assert_eq!(err.code, "CAST_002", "{label}: {err:?}");
			assert_eq!(err.fragment.text(), "d", "{label}: the error must name the column");
			assert!(
				err.notes.iter().any(|n| n.starts_with(&format!("row {row} "))),
				"{label}: the error must name row {row}: {err:?}"
			);
			assert_eq!(TestEngine::row_count(&t.query(&format!("FROM {target}"))), 0, "{label}");
		}
	}
}

#[test]
fn bulk_inserting_text_after_a_float_into_a_float64_column_is_the_cast_error_naming_column_and_row() {
	// Rows are gathered into one column buffer, so a later row of another type must not panic the push.
	let t = engine("float64");

	assert_cast_error_on_row(&t, "float64", &[Value::float64(1.5), Value::Utf8("abc".to_string())], 2);
}

#[test]
fn bulk_inserting_text_before_a_float_into_a_float64_column_is_the_cast_error_naming_column_and_row() {
	// Text in the first row types the buffer as utf8, so the float after it must not panic the push.
	let t = engine("float64");

	assert_cast_error_on_row(&t, "float64", &[Value::Utf8("abc".to_string()), Value::float64(1.5)], 1);
}

#[test]
fn bulk_inserting_text_after_none_into_an_optional_float64_column_is_the_cast_error_naming_column_and_row() {
	// A none first row leaves the buffer untyped, so the text must still be cast and refused, never encoded.
	let t = engine("Option(float64)");

	assert_cast_error_on_row(&t, "Option(float64)", &[Value::none(), Value::Utf8("abc".to_string())], 2);
}

#[test]
fn bulk_inserting_castable_values_of_mixed_types_stores_them_as_the_column_type() {
	// Unchecked mode skips validation, not coercion, so an int32 must never reach a float64 slot uncast.
	let cases: [(&str, Vec<Value>, Vec<Value>); 4] = [
		("float64", vec![Value::Int32(1), Value::float64(2.5)], vec![Value::float64(1.0), Value::float64(2.5)]),
		(
			"float64",
			vec![Value::Utf8("1.5".to_string()), Value::float64(2.5)],
			vec![Value::float64(1.5), Value::float64(2.5)],
		),
		("int64", vec![Value::Int32(1), Value::Int64(2)], vec![Value::Int64(1), Value::Int64(2)]),
		("int32", vec![Value::Bool(true), Value::Int32(2)], vec![Value::Int32(1), Value::Int32(2)]),
	];
	for (column_type, values, stored) in cases {
		for target in TARGETS {
			for mode in MODES {
				let t = engine(column_type);
				let label = format!("{column_type} {target} {mode:?} {values:?}");
				bulk(&t, target, mode, &values).unwrap_or_else(|e| panic!("{label}: {e:?}"));
				assert_eq!(stored_by_key(&t, target), stored, "{label}");
			}
		}
	}
}

fn batch_from_frame(frame: &Frame) -> RecordBatch {
	collect_batch(&frame.layout, &frame.rows).unwrap()
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}

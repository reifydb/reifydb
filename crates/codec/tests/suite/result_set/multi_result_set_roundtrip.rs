// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Multi result set RBCF round trips where only some result sets carry populated system columns. A result set
//! whose metadata arrays are present shifts the byte offsets of everything after it, so a decoder
//! that mistakes their length reads the next column descriptor misaligned.

use reifydb_codec::result_set::{
	ResultSet, decode::decode_result_sets, encode::encode_result_sets, options::EncodeOptions,
};
use reifydb_testing_core::rows::row_values;
use reifydb_value::value::{Value, datetime::DateTime, system_columns::SystemColumn, value_type::ValueType};

use crate::result_set::common::{ColumnData, ColumnRead, columns, data, result_set_of, with_system};

fn assert_col_data_eq(a: &ColumnRead, b: &ColumnRead) {
	assert_eq!(a.len(), b.len(), "column length mismatch");
	for i in 0..a.len() {
		let va = a.get_value(i);
		let vb = b.get_value(i);
		assert_eq!(va, vb, "mismatch at index {}: {:?} != {:?}", i, va, vb);
	}
}

fn names(result_set: &ResultSet) -> Vec<String> {
	columns(result_set).into_iter().map(|(name, _)| name).collect()
}

fn system_values(result_set: &ResultSet, column: SystemColumn) -> Vec<Value> {
	match columns(result_set).iter().any(|(name, _)| name == column.name()) {
		true => row_values(&result_set.layout, &result_set.rows, column.name()),
		false => Vec::new(),
	}
}

fn row_numbers(result_set: &ResultSet) -> Vec<u64> {
	system_values(result_set, SystemColumn::RowNumbers)
		.into_iter()
		.map(|value| match value {
			Value::Uint64(row_number) => row_number,
			other => panic!("a row number column holds {other:?}"),
		})
		.collect()
}

fn timestamps(result_set: &ResultSet, column: SystemColumn) -> Vec<DateTime> {
	system_values(result_set, column)
		.into_iter()
		.map(|value| match value {
			Value::DateTime(datetime) => datetime,
			other => panic!("a {column} column holds {other:?}"),
		})
		.collect()
}

fn assert_result_set_eq(a: &ResultSet, b: &ResultSet) {
	let (rows_a, rows_b) = (row_numbers(a), row_numbers(b));
	assert_eq!(rows_a.len(), rows_b.len(), "row_numbers length mismatch");
	for (i, (ra, rb)) in rows_a.iter().zip(rows_b).enumerate() {
		assert_eq!(*ra, rb, "row_number mismatch at {}", i);
	}
	let (time_a, time_b) = (timestamps(a, SystemColumn::Time), timestamps(b, SystemColumn::Time));
	assert_eq!(time_a.len(), time_b.len(), "time length mismatch");
	for (i, (ta, tb)) in time_a.iter().zip(time_b).enumerate() {
		assert_eq!(ta.to_nanos(), tb.to_nanos(), "time mismatch at {}", i);
	}
	let (columns_a, columns_b) = (columns(a), columns(b));
	assert_eq!(columns_a.len(), columns_b.len(), "column count mismatch");
	for ((na, column_a), (nb, column_b)) in columns_a.iter().zip(&columns_b) {
		assert_eq!(na, nb);
		assert_col_data_eq(column_a, column_b);
	}
}

fn round_trip_multi(result_sets: Vec<ResultSet>) {
	let encoded = encode_result_sets(&result_sets, &EncodeOptions::default()).expect("encode failed");
	let decoded = decode_result_sets(&encoded).expect("decode failed");
	assert_eq!(decoded.len(), result_sets.len(), "result set count mismatch");
	for (i, (orig, dec)) in result_sets.iter().zip(decoded.iter()).enumerate() {
		assert_result_set_eq_with_idx(i, orig, dec);
	}
}

fn assert_result_set_eq_with_idx(idx: usize, a: &ResultSet, b: &ResultSet) {
	assert_eq!(columns(a).len(), columns(b).len(), "result set[{idx}] column count mismatch");
	for (na, nb) in names(a).into_iter().zip(names(b)) {
		assert_eq!(na, nb, "result set[{idx}] column name mismatch");
	}
	assert_result_set_eq(a, b);
}

fn int32(values: Vec<i32>) -> ColumnData {
	data(ValueType::Int32, values.into_iter().map(Value::Int32))
}

fn utf8(values: Vec<&str>) -> ColumnData {
	data(ValueType::Utf8, values.into_iter().map(|value| Value::Utf8(value.to_string())))
}

fn row_number_array(values: Vec<u64>) -> Vec<Value> {
	values.into_iter().map(Value::Uint64).collect()
}

fn datetimes(nanos: impl IntoIterator<Item = i64>) -> Vec<Value> {
	nanos.into_iter().map(|n| Value::DateTime(DateTime::from_nanos(n))).collect()
}

fn result_set_int32(name: &str, values: Vec<i32>) -> ResultSet {
	result_set_of(vec![(name, int32(values))])
}

fn result_set_with_metadata(name: &str, values: Vec<i32>) -> ResultSet {
	let n = values.len();
	let result_set = result_set_int32(name, values);
	let result_set = with_system(
		result_set,
		SystemColumn::RowNumbers,
		row_number_array((0..n).map(|i| (i as u64) + 1).collect()),
	);
	with_system(result_set, SystemColumn::Time, datetimes((0..n).map(|i| (i as i64) * 3_000_000)))
}

#[test]
fn two_result_sets_no_metadata() {
	round_trip_multi(vec![result_set_int32("a", vec![1, 2]), result_set_int32("b", vec![10, 20])]);
}

#[test]
fn two_result_sets_both_with_metadata() {
	round_trip_multi(vec![
		result_set_with_metadata("a", vec![1, 2, 3]),
		result_set_with_metadata("b", vec![10, 20, 30]),
	]);
}

#[test]
fn metadata_then_no_metadata() {
	round_trip_multi(vec![result_set_with_metadata("a", vec![1, 2, 3]), result_set_int32("b", vec![10, 20, 30])]);
}

#[test]
fn no_metadata_then_metadata() {
	round_trip_multi(vec![result_set_int32("a", vec![1, 2, 3]), result_set_with_metadata("b", vec![10, 20, 30])]);
}

#[test]
fn three_result_sets_alternating_metadata() {
	round_trip_multi(vec![
		result_set_with_metadata("a", vec![1]),
		result_set_int32("b", vec![100, 200]),
		result_set_with_metadata("c", vec![3, 4, 5]),
	]);
}

#[test]
fn two_result_sets_only_row_numbers() {
	let result_set1 = with_system(
		result_set_int32("v", vec![10, 20]),
		SystemColumn::RowNumbers,
		row_number_array(vec![1, 2]),
	);
	let result_set2 =
		with_system(result_set_int32("w", vec![30]), SystemColumn::RowNumbers, row_number_array(vec![3]));
	round_trip_multi(vec![result_set1, result_set2]);
}

#[test]
fn two_result_sets_only_time() {
	let result_set1 = with_system(result_set_int32("v", vec![1, 2]), SystemColumn::Time, datetimes([100, 200]));
	let result_set2 = with_system(result_set_int32("w", vec![3]), SystemColumn::Time, datetimes([300]));
	round_trip_multi(vec![result_set1, result_set2]);
}

#[test]
fn result_set_with_only_metadata_take_one_then_aggregate() {
	// The narrowest case: a single-row result set whose metadata arrays are length 1, followed by a
	// multi-row result set with none, so a decoder that reuses the first result set's lengths misaligns.
	let sort_take_result_set = result_set_of(vec![
		("base_mint", utf8(vec!["So11111111111111111111111111111111111111112"])),
		("close_usd", int32(vec![86])),
	]);
	let sort_take_result_set =
		with_system(sort_take_result_set, SystemColumn::RowNumbers, row_number_array(vec![42]));
	let sort_take_result_set =
		with_system(sort_take_result_set, SystemColumn::Time, datetimes([1_777_056_096_000_000_000i64]));
	let aggregate_result_set = result_set_of(vec![
		(
			"quote_mint",
			utf8(vec![
				"EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
				"Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",
			]),
		),
		("c", int32(vec![19, 21])),
	]);
	round_trip_multi(vec![sort_take_result_set, aggregate_result_set]);
}

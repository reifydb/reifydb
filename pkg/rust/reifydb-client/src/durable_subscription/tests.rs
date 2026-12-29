// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing_core::rows::{layout_of, rows_of};
use reifydb_value::value::value_type::{ValueType, type_spec::TypeSpec};
use serde_json::Value as JsonValue;

use super::*;

fn records(columns: Vec<(&str, Vec<&str>)>) -> DurableRecords {
	let fields: Vec<(&str, TypeSpec)> =
		columns.iter().map(|(name, _)| (*name, TypeSpec::bare(ValueType::Utf8))).collect();
	let layout = layout_of(&fields);
	let count = columns.first().map_or(0, |(_, values)| values.len());
	let rows = (0..count)
		.map(|row| columns.iter().map(|(name, values)| (*name, Value::Utf8(values[row].to_string()))).collect())
		.collect();
	let result_set = ResultSet::new(&layout, rows_of(&layout, rows)).expect("utf8 columns form a result set");
	DurableRecords::decoded("d-1".to_string(), "test".to_string(), JsonValue::Null, Ok(vec![result_set]))
}

#[test]
fn marks_sort_into_their_outcome_and_unmarked_records_stay_out() {
	// An unmarked record must reach no outcome list, otherwise an acknowledge would settle work nobody did.
	let records = records(vec![("token", vec!["t1", "t2", "t3", "t4"])]);
	let all: Vec<&DurableRecord> = records.iter().collect();

	records.mark_accept(all[0]);
	records.mark_release(all[1]);
	records.mark_reject(all[2]);

	assert_eq!(records.marked(DurableMark::Accept), ["t1"]);
	assert_eq!(records.marked(DurableMark::Release), ["t2"]);
	assert_eq!(records.marked(DurableMark::Reject), ["t3"]);
	assert_eq!(records.tokens(), ["t1", "t2", "t3", "t4"]);
}

#[test]
fn a_second_mark_replaces_the_first() {
	// A re-marked token must sit in exactly one outcome list, otherwise the server settles it twice.
	let records = records(vec![("token", vec!["t1"])]);
	let record = records.iter().next().unwrap();

	records.mark_accept(record);
	records.mark_reject(record);

	assert!(records.marked(DurableMark::Accept).is_empty());
	assert_eq!(records.marked(DurableMark::Reject), ["t1"]);
}

#[test]
fn records_without_a_token_column_carry_a_decode_error() {
	// Without tokens nothing can be acknowledged, so the batch must say so instead of looking empty.
	let records = records(vec![("id", vec!["1"])]);

	assert!(records.is_empty());
	assert_eq!(records.decode_error.as_deref(), Some("records carry no `token` column"));
}

#[test]
fn a_failed_decode_carries_its_error_and_no_records() {
	// A push that cannot be decoded must surface its error, never pass as an empty batch.
	let records =
		DurableRecords::decoded("d-1".to_string(), "test".to_string(), JsonValue::Null, Err("bad".to_string()));

	assert!(records.is_empty());
	assert_eq!(records.decode_error.as_deref(), Some("bad"));
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, FieldRef, Schema};
use reifydb_extension::block_encoding::{BlockEncoding, BoundBlockEncoding};
use reifydb_value::value::Value;

use super::DeltaEncoding;

fn fields(extra: &[(&str, DataType, bool)]) -> Vec<FieldRef> {
	let mut fields: Vec<FieldRef> = vec![Arc::new(Field::new("k", DataType::UInt64, false))];
	fields.extend(extra.iter().map(|(name, ty, nullable)| Arc::new(Field::new(*name, ty.clone(), *nullable))));
	fields
}

fn config(column: &str) -> Vec<(String, Value)> {
	vec![("column".to_string(), Value::Utf8(column.to_string()))]
}

fn bound() -> Box<dyn BoundBlockEncoding> {
	DeltaEncoding::new().bind(&fields(&[("value", DataType::Int64, false)]), &config("value")).unwrap()
}

fn batch(keys: Vec<u64>, values: Vec<i64>) -> RecordBatch {
	let columns: Vec<ArrayRef> = vec![Arc::new(UInt64Array::from(keys)), Arc::new(Int64Array::from(values))];
	RecordBatch::try_new(Arc::new(Schema::new(fields(&[("value", DataType::Int64, false)]))), columns).unwrap()
}

fn int64(batch: &RecordBatch, index: usize) -> Vec<i64> {
	batch.column(index).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()
}

fn bind_error(user: &[FieldRef], column: &str) -> String {
	let diagnostic = DeltaEncoding::new().bind(user, &config(column)).err().expect("bind must fail").diagnostic();
	assert_eq!(diagnostic.code, "BENC_008", "{diagnostic:?}");
	diagnostic.message
}

#[test]
fn delta_round_trips_values_with_overflowing_steps() {
	let user = batch(vec![3, 2, 1], vec![i64::MAX, i64::MIN, 7]);
	let bound = bound();
	let stored = bound.encode(user.clone()).unwrap();
	assert_eq!(bound.decode(1, stored).unwrap(), user);
}

#[test]
fn delta_stores_differences_after_the_first_row() {
	let stored = bound().encode(batch(vec![1, 2, 3], vec![10, 13, 9])).unwrap();
	assert_eq!(int64(&stored, 1), vec![10, 3, -4]);
}

#[test]
fn delta_leaves_every_other_column_untouched() {
	let user = batch(vec![5, 9, 11], vec![10, 13, 9]);
	let stored = bound().encode(user.clone()).unwrap();
	assert_eq!(stored.column(0), user.column(0));
}

#[test]
fn delta_rejects_a_version_it_never_wrote() {
	let bound = DeltaEncoding::with_version(1)
		.bind(&fields(&[("value", DataType::Int64, false)]), &config("value"))
		.unwrap();
	let stored = bound.encode(batch(vec![1], vec![1])).unwrap();
	assert!(bound.decode(2, stored).is_err());
}

#[test]
fn delta_bind_rejects_missing_column_wrong_type_and_optional() {
	let user = fields(&[
		("value", DataType::Int64, false),
		("f", DataType::Float64, false),
		("o", DataType::Int64, true),
	]);
	for column in ["nope", "f", "o"] {
		let message = bind_error(&user, column);
		assert!(message.contains(&format!("`{column}`")), "{message}");
	}
	assert!(DeltaEncoding::new().bind(&user, &config("value")).is_ok());
}

#[test]
fn delta_bind_rejects_a_user_column_named_like_its_stored_column() {
	let user = fields(&[("value", DataType::Int64, false), ("value_delta", DataType::Int64, false)]);
	let message = bind_error(&user, "value");
	assert!(message.contains("value_delta"), "{message}");
}

#[test]
fn delta_stores_the_column_as_column_delta() {
	let stored = bound().encode(batch(vec![1, 2, 3], vec![10, 13, 9])).unwrap();
	let names: Vec<String> = stored.schema().fields().iter().map(|f| f.name().to_string()).collect();
	assert_eq!(names, vec!["k", "value_delta"]);
}

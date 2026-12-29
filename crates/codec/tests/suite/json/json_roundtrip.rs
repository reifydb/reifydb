// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{slice::from_ref, sync::Arc};

use reifydb_codec::{
	json::{from::result_sets_from_json, to::result_sets_to_json},
	result_set::{ResultSet, rows::Rows},
	row::{layout::RowLayout, view::Row},
};
use reifydb_testing_core::rows::normalized_columns;
use reifydb_value::value::{
	Value,
	blob::Blob,
	value_type::{ValueType, field::FieldType},
};
use smallvec::SmallVec;

fn result_set(columns: Vec<(&str, ValueType, Vec<Value>)>) -> ResultSet {
	result_set_of(columns.into_iter().map(|(name, value_type, values)| (name, value_type.into(), values)).collect())
}

fn result_set_of(columns: Vec<(&str, FieldType, Vec<Value>)>) -> ResultSet {
	let len = columns.first().map_or(0, |(_, _, values)| values.len());
	let layout =
		RowLayout::overlay(columns.iter().map(|(name, field_type, _)| (name.to_string(), field_type.clone())))
			.unwrap();
	let rows = (0..len)
		.map(|row| {
			Row::new(SmallVec::new(), columns.iter().map(|(_, _, values)| values[row].clone()).collect())
		})
		.collect();
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
}

fn round_trip(result_set: ResultSet) {
	let json = result_sets_to_json(from_ref(&result_set)).expect("to_json failed");
	let decoded = result_sets_from_json(&json).expect("from_json failed");
	assert_eq!(decoded.len(), 1);
	let got = &decoded[0];
	let (columns_a, columns_b) =
		(normalized_columns(&result_set.layout, &result_set.rows), normalized_columns(&got.layout, &got.rows));
	assert_eq!(columns_a.len(), columns_b.len());
	for ((name_a, a), (name_b, b)) in columns_a.iter().zip(&columns_b) {
		assert_eq!(name_a, name_b, "column name mismatch");
		assert_eq!(a.len(), b.len(), "column len mismatch");
		for i in 0..a.len() {
			assert_eq!(a[i], b[i], "cell {} of {} differs", i, name_a);
		}
	}
}

#[test]
fn empty_result_set() {
	round_trip(result_set(vec![]));
}

#[test]
fn primitives() {
	round_trip(result_set(vec![
		("b", ValueType::Bool, vec![true, false, true].into_iter().map(Value::Bool).collect()),
		("i4", ValueType::Int32, vec![-1, 0, i32::MAX].into_iter().map(Value::Int32).collect()),
		("u8", ValueType::Uint64, vec![0, 1, u64::MAX].into_iter().map(Value::Uint64).collect()),
		(
			"s",
			ValueType::Utf8,
			vec!["".to_string(), "hello".to_string(), "日本語".to_string()]
				.into_iter()
				.map(Value::Utf8)
				.collect(),
		),
		(
			"blob",
			ValueType::Blob,
			vec![Blob::new(vec![]), Blob::new(vec![0xde, 0xad, 0xbe, 0xef]), Blob::new(vec![0x00, 0xff])]
				.into_iter()
				.map(Value::Blob)
				.collect(),
		),
	]));
}

#[test]
fn option_with_nones() {
	let inner = vec![Value::Int32(10), Value::none_of(ValueType::Int32), Value::Int32(30)];
	let field_type = FieldType {
		optional: true,
		..FieldType::from(ValueType::Int32)
	};
	round_trip(result_set_of(vec![("maybe", field_type, inner)]));
}

#[test]
fn multi_result_set_serialization() {
	let result_sets = vec![
		result_set(vec![("a", ValueType::Int32, vec![Value::Int32(1), Value::Int32(2)])]),
		result_set(vec![("b", ValueType::Utf8, vec![Value::Utf8("x".to_string())])]),
	];
	let json = result_sets_to_json(&result_sets).expect("to_json failed");
	let decoded = result_sets_from_json(&json).expect("from_json failed");
	assert_eq!(decoded.len(), 2);
}

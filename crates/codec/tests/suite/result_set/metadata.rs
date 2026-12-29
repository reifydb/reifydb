// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_codec::{
	error::DecodeError,
	result_set::{
		ResultSet, decode::decode_result_sets, encode::encode_result_sets, format::Encoding,
		options::EncodeOptions,
	},
};
use reifydb_testing_core::rows::row_values;
use reifydb_value::value::{
	Value, date::Date, datetime::DateTime, system_columns::SystemColumn, value_type::ValueType,
};

use crate::result_set::common::{
	ColumnRead, columns, data, optional, result_set_of, result_set_without_columns, with_system,
};

fn assert_col_data_eq(a: &ColumnRead, b: &ColumnRead) {
	assert_eq!(a.len(), b.len(), "column length mismatch");
	for i in 0..a.len() {
		let va = a.get_value(i);
		let vb = b.get_value(i);
		assert_eq!(va, vb, "mismatch at index {}: {:?} != {:?}", i, va, vb);
	}
}

fn assert_result_set_eq(a: &ResultSet, b: &ResultSet) {
	assert_eq!(a.op, b.op, "the op rides the result set header and must survive a round trip");
	let (rows_a, rows_b) = (system_values(a, SystemColumn::RowNumbers), system_values(b, SystemColumn::RowNumbers));
	assert_eq!(rows_a.len(), rows_b.len());
	for (i, (ra, rb)) in rows_a.iter().zip(rows_b).enumerate() {
		assert_eq!(*ra, rb, "row_number mismatch at {}", i);
	}
	assert_eq!(system_values(a, SystemColumn::Time).len(), system_values(b, SystemColumn::Time).len());
	let (columns_a, columns_b) = (columns(a), columns(b));
	assert_eq!(columns_a.len(), columns_b.len());
	for ((name_a, column_a), (name_b, column_b)) in columns_a.iter().zip(&columns_b) {
		assert_eq!(name_a, name_b);
		assert_col_data_eq(column_a, column_b);
	}
}

fn system_values(result_set: &ResultSet, column: SystemColumn) -> Vec<Value> {
	match has_system_column(result_set, column) {
		true => row_values(&result_set.layout, &result_set.rows, column.name()),
		false => Vec::new(),
	}
}

fn has_system_column(result_set: &ResultSet, column: SystemColumn) -> bool {
	columns(result_set).iter().any(|(name, _)| name == column.name())
}

fn round_trip(result_set: ResultSet) {
	let encoded = encode_result_sets(from_ref(&result_set), &EncodeOptions::default()).expect("encode failed");
	let decoded = decode_result_sets(&encoded).expect("decode failed");
	assert_eq!(decoded.len(), 1);
	assert_result_set_eq(&result_set, &decoded[0]);
}

fn datetimes(nanos: &[i64]) -> Vec<Value> {
	nanos.iter().map(|&n| Value::DateTime(DateTime::from_nanos(n))).collect()
}

#[test]
fn empty_result_set() {
	let result_set = result_set_without_columns();
	round_trip(result_set);
}

#[test]
fn result_set_with_metadata() {
	let result_set =
		result_set_of(vec![("x", data(ValueType::Int32, vec![10, 20, 30].into_iter().map(Value::Int32)))]);
	let result_set = with_system(
		result_set,
		SystemColumn::RowNumbers,
		vec![Value::Uint64(1), Value::Uint64(2), Value::Uint64(3)],
	);
	let result_set =
		with_system(result_set, SystemColumn::Time, datetimes(&[7_000_000_000, 8_000_000_000, 9_000_000_000]));
	round_trip(result_set);
}

#[test]
fn multi_result_set() {
	let result_set1 = result_set_of(vec![("a", data(ValueType::Int32, vec![1, 2].into_iter().map(Value::Int32)))]);
	let result_set2 = result_set_of(vec![(
		"b",
		data(ValueType::Utf8, vec!["x".to_string(), "y".to_string()].into_iter().map(Value::Utf8)),
	)]);
	let encoded = encode_result_sets(&[result_set1.clone(), result_set2.clone()], &EncodeOptions::default())
		.expect("encode failed");
	let decoded = decode_result_sets(&encoded).expect("decode failed");
	assert_eq!(decoded.len(), 2);
	assert_result_set_eq(&result_set1, &decoded[0]);
	assert_result_set_eq(&result_set2, &decoded[1]);
}

#[test]
fn empty_columns() {
	let result_set = result_set_of(vec![
		("empty_ints", data(ValueType::Int32, Vec::<i32>::new().into_iter().map(Value::Int32))),
		("empty_strings", data(ValueType::Utf8, Vec::<String>::new().into_iter().map(Value::Utf8))),
	]);
	round_trip(result_set);
}

#[test]
fn empty_result_set_keeps_the_row_numbers_flag() {
	// A client must see #rownum on an empty answer too, so the flag cannot be derived from a non-empty list.
	let user_only =
		result_set_of(vec![("x", data(ValueType::Int32, Vec::<i32>::new().into_iter().map(Value::Int32)))]);
	let result_set = with_system(user_only.clone(), SystemColumn::RowNumbers, Vec::new());

	let encoded = encode_result_sets(from_ref(&result_set), &EncodeOptions::default()).expect("encode failed");
	let decoded = decode_result_sets(&encoded).expect("decode failed");

	assert_eq!(decoded.len(), 1);
	assert!(
		has_system_column(&decoded[0], SystemColumn::RowNumbers),
		"a 0-row result set with row numbers must decode with the flag set"
	);
	assert!(system_values(&decoded[0], SystemColumn::RowNumbers).is_empty());
	let without = decode_result_sets(
		&encode_result_sets(&[user_only], &EncodeOptions::default()).expect("encode failed"),
	)
	.expect("decode failed");
	assert!(
		!has_system_column(&without[0], SystemColumn::RowNumbers),
		"a result set without row numbers must not gain the flag"
	);
}

#[test]
fn invalid_magic() {
	let mut data =
		encode_result_sets(&[result_set_without_columns()], &EncodeOptions::default()).expect("encode failed");
	data[0] = 0xFF; // corrupt magic
	let result = decode_result_sets(&data);
	assert!(matches!(result, Err(DecodeError::InvalidMagic(_))));
}

#[test]
fn column_decode_error_includes_name() {
	let result_set = result_set_of(vec![(
		"test_col",
		data(
			ValueType::Date,
			vec![
				Date::from_days_since_epoch(0).unwrap(),
				Date::from_days_since_epoch(1).unwrap(),
				Date::from_days_since_epoch(2).unwrap(),
			]
			.into_iter()
			.map(Value::Date),
		),
	)]);
	let encoded = encode_result_sets(&[result_set], &EncodeOptions::default()).expect("encode failed");

	// Byte 40 is the column descriptor's nones_len: msg header 16 + result set header 12 + descriptor
	// offset 12. An impossible length there must be reported against the column, not swallowed.
	let mut corrupted = encoded.clone();
	corrupted[40..44].copy_from_slice(&9999u32.to_le_bytes());

	let err = decode_result_sets(&corrupted).unwrap_err();
	match err {
		DecodeError::ColumnDecodeFailed {
			column_name,
			..
		} => {
			assert_eq!(column_name, "test_col");
		}
		_ => panic!("expected ColumnDecodeFailed error"),
	}
}

#[test]
fn unsupported_version() {
	let mut data =
		encode_result_sets(&[result_set_without_columns()], &EncodeOptions::default()).expect("encode failed");
	// The version is the u16 at bytes 4..6, right after the magic.
	data[4] = 0xFE;
	data[5] = 0xCA;
	let result = decode_result_sets(&data);
	assert!(matches!(result, Err(DecodeError::UnsupportedVersion(_))));
}

#[test]
fn unexpected_eof_msg_header() {
	let data =
		encode_result_sets(&[result_set_without_columns()], &EncodeOptions::default()).expect("encode failed");
	for i in 1..16 {
		let result = decode_result_sets(&data[..i]);
		assert!(matches!(result, Err(DecodeError::UnexpectedEof { .. })));
	}
}

#[test]
fn metadata_combinations() {
	// Each metadata array is independently present, so the flag byte has to be read per array
	// rather than as all-or-nothing.
	let result_set1 = result_set_of(vec![("v", data(ValueType::Int32, vec![10].into_iter().map(Value::Int32)))]);
	let result_set1 = with_system(result_set1, SystemColumn::RowNumbers, vec![Value::Uint64(1)]);
	round_trip(result_set1);

	let result_set2 = result_set_of(vec![("v", data(ValueType::Int32, vec![10].into_iter().map(Value::Int32)))]);
	let result_set2 = with_system(result_set2, SystemColumn::Time, datetimes(&[300]));
	round_trip(result_set2);
}

#[test]
fn empty_column_name() {
	let result_set = result_set_of(vec![("", data(ValueType::Int32, vec![1, 2, 3].into_iter().map(Value::Int32)))]);
	round_trip(result_set);
}

#[test]
fn mixed_types_result_set() {
	let result_set = result_set_of(vec![
		("id", data(ValueType::Int64, vec![1, 2, 3].into_iter().map(Value::Int64))),
		(
			"name",
			data(
				ValueType::Utf8,
				vec!["alice".to_string(), "bob".to_string(), "charlie".to_string()]
					.into_iter()
					.map(Value::Utf8),
			),
		),
		("active", data(ValueType::Bool, vec![true, false, true].into_iter().map(Value::Bool))),
		(
			"email",
			optional(
				data(
					ValueType::Utf8,
					vec!["a@b.com".to_string(), "".to_string(), "c@d.com".to_string()]
						.into_iter()
						.map(Value::Utf8),
				),
				&[true, false, true],
			),
		),
	]);
	round_trip(result_set);
}

#[test]
fn heuristics_threshold_small_columns() {
	// Below RowCount::MIN the heuristic refuses every compressed encoding, since the per-encoding
	// overhead would exceed the saving.
	let values: Vec<i32> = (1..=3).collect();
	let result_set = result_set_of(vec![("small", data(ValueType::Int32, values.into_iter().map(Value::Int32)))]);
	let encoded = encode_result_sets(&[result_set], &EncodeOptions::default()).expect("encode failed");
	// Byte 29 is the first column's encoding byte: msg header 16 + result set header 12 + type code 1.
	assert_eq!(encoded[29], Encoding::Plain as u8);
}

#[test]
fn compression_none_forces_plain() {
	let values: Vec<i32> = (1..=500).collect();
	let result_set = result_set_of(vec![("seq", data(ValueType::Int32, values.into_iter().map(Value::Int32)))]);
	let encoded = encode_result_sets(from_ref(&result_set), &EncodeOptions::none()).expect("encode failed");
	// A sequence this regular would delta-encode to a fraction of its size, so exceeding the raw
	// 500 * 4 bytes proves compression really was disabled.
	assert!(encoded.len() > 2000, "expected plain (no compression), got {} bytes", encoded.len());
	let decoded = decode_result_sets(&encoded).expect("decode failed");
	assert_eq!(decoded.len(), 1);
	assert_result_set_eq(&result_set, &decoded[0]);
}

#[test]
fn compression_max_round_trip() {
	let values: Vec<i32> = (1..=500).collect();
	let result_set = result_set_of(vec![("seq", data(ValueType::Int32, values.into_iter().map(Value::Int32)))]);
	let encoded = encode_result_sets(from_ref(&result_set), &EncodeOptions::max()).expect("encode failed");
	let decoded = decode_result_sets(&encoded).expect("decode failed");
	assert_eq!(decoded.len(), 1);
	assert_result_set_eq(&result_set, &decoded[0]);
}

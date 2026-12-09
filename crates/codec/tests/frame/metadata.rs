// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_codec::{
	error::DecodeError,
	frame::{Frame, decode::decode_frames, encode::encode_frames, format::Encoding, options::EncodeOptions},
};
use reifydb_testing_flow::rows::row_values;
use reifydb_value::value::{
	Value, date::Date, datetime::DateTime, system_columns::SystemColumn, value_type::ValueType,
};

use crate::common::{ColumnRead, columns, data, frame_of, frame_without_columns, optional, with_system};

fn assert_col_data_eq(a: &ColumnRead, b: &ColumnRead) {
	assert_eq!(a.len(), b.len(), "column length mismatch");
	for i in 0..a.len() {
		let va = a.get_value(i);
		let vb = b.get_value(i);
		assert_eq!(va, vb, "mismatch at index {}: {:?} != {:?}", i, va, vb);
	}
}

fn assert_frame_eq(a: &Frame, b: &Frame) {
	assert_eq!(a.op, b.op, "the op rides the frame header and must survive a round trip");
	let (rows_a, rows_b) = (system_values(a, SystemColumn::RowNumbers), system_values(b, SystemColumn::RowNumbers));
	assert_eq!(rows_a.len(), rows_b.len());
	for (i, (ra, rb)) in rows_a.iter().zip(rows_b).enumerate() {
		assert_eq!(*ra, rb, "row_number mismatch at {}", i);
	}
	assert_eq!(system_values(a, SystemColumn::CreatedAt).len(), system_values(b, SystemColumn::CreatedAt).len());
	assert_eq!(system_values(a, SystemColumn::UpdatedAt).len(), system_values(b, SystemColumn::UpdatedAt).len());
	assert_eq!(system_values(a, SystemColumn::Time).len(), system_values(b, SystemColumn::Time).len());
	let (columns_a, columns_b) = (columns(a), columns(b));
	assert_eq!(columns_a.len(), columns_b.len());
	for ((name_a, column_a), (name_b, column_b)) in columns_a.iter().zip(&columns_b) {
		assert_eq!(name_a, name_b);
		assert_col_data_eq(column_a, column_b);
	}
}

fn system_values(frame: &Frame, column: SystemColumn) -> Vec<Value> {
	match has_system_column(frame, column) {
		true => row_values(&frame.layout, &frame.rows, column.name()),
		false => Vec::new(),
	}
}

fn has_system_column(frame: &Frame, column: SystemColumn) -> bool {
	columns(frame).iter().any(|(name, _)| name == column.name())
}

fn round_trip(frame: Frame) {
	let encoded = encode_frames(from_ref(&frame), &EncodeOptions::default()).expect("encode failed");
	let decoded = decode_frames(&encoded).expect("decode failed");
	assert_eq!(decoded.len(), 1);
	assert_frame_eq(&frame, &decoded[0]);
}

fn datetimes(nanos: &[i64]) -> Vec<Value> {
	nanos.iter().map(|&n| Value::DateTime(DateTime::from_nanos(n))).collect()
}

#[test]
fn empty_frame() {
	let frame = frame_without_columns();
	round_trip(frame);
}

#[test]
fn frame_with_metadata() {
	let frame = frame_of(vec![("x", data(ValueType::Int32, vec![10, 20, 30].into_iter().map(Value::Int32)))]);
	let frame = with_system(frame, SystemColumn::RowNumbers, vec![Value::Uint64(1), Value::Uint64(2), Value::Uint64(3)]);
	let frame =
		with_system(frame, SystemColumn::CreatedAt, datetimes(&[1_000_000_000, 2_000_000_000, 3_000_000_000]));
	let frame =
		with_system(frame, SystemColumn::UpdatedAt, datetimes(&[4_000_000_000, 5_000_000_000, 6_000_000_000]));
	let frame = with_system(frame, SystemColumn::Time, datetimes(&[7_000_000_000, 8_000_000_000, 9_000_000_000]));
	round_trip(frame);
}

#[test]
fn multi_frame() {
	let frame1 = frame_of(vec![("a", data(ValueType::Int32, vec![1, 2].into_iter().map(Value::Int32)))]);
	let frame2 = frame_of(vec![(
		"b",
		data(ValueType::Utf8, vec!["x".to_string(), "y".to_string()].into_iter().map(Value::Utf8)),
	)]);
	let encoded =
		encode_frames(&[frame1.clone(), frame2.clone()], &EncodeOptions::default()).expect("encode failed");
	let decoded = decode_frames(&encoded).expect("decode failed");
	assert_eq!(decoded.len(), 2);
	assert_frame_eq(&frame1, &decoded[0]);
	assert_frame_eq(&frame2, &decoded[1]);
}

#[test]
fn empty_columns() {
	let frame = frame_of(vec![
		("empty_ints", data(ValueType::Int32, Vec::<i32>::new().into_iter().map(Value::Int32))),
		("empty_strings", data(ValueType::Utf8, Vec::<String>::new().into_iter().map(Value::Utf8))),
	]);
	round_trip(frame);
}

#[test]
fn empty_frame_keeps_the_row_numbers_flag() {
	// A client must see #rownum on an empty answer too, so the flag cannot be derived from a non-empty list.
	let user_only = frame_of(vec![("x", data(ValueType::Int32, Vec::<i32>::new().into_iter().map(Value::Int32)))]);
	let frame = with_system(user_only.clone(), SystemColumn::RowNumbers, Vec::new());

	let encoded = encode_frames(from_ref(&frame), &EncodeOptions::default()).expect("encode failed");
	let decoded = decode_frames(&encoded).expect("decode failed");

	assert_eq!(decoded.len(), 1);
	assert!(
		has_system_column(&decoded[0], SystemColumn::RowNumbers),
		"a 0-row frame with row numbers must decode with the flag set"
	);
	assert!(system_values(&decoded[0], SystemColumn::RowNumbers).is_empty());
	let without = decode_frames(&encode_frames(&[user_only], &EncodeOptions::default()).expect("encode failed"))
		.expect("decode failed");
	assert!(
		!has_system_column(&without[0], SystemColumn::RowNumbers),
		"a frame without row numbers must not gain the flag"
	);
}

#[test]
fn invalid_magic() {
	let mut data = encode_frames(&[frame_without_columns()], &EncodeOptions::default()).expect("encode failed");
	data[0] = 0xFF; // corrupt magic
	let result = decode_frames(&data);
	assert!(matches!(result, Err(DecodeError::InvalidMagic(_))));
}

#[test]
fn column_decode_error_includes_name() {
	let frame = frame_of(vec![(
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
	let encoded = encode_frames(&[frame], &EncodeOptions::default()).expect("encode failed");

	// Byte 40 is the column descriptor's nones_len: msg header 16 + frame header 12 + descriptor
	// offset 12. An impossible length there must be reported against the column, not swallowed.
	let mut corrupted = encoded.clone();
	corrupted[40..44].copy_from_slice(&9999u32.to_le_bytes());

	let err = decode_frames(&corrupted).unwrap_err();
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
	let mut data = encode_frames(&[frame_without_columns()], &EncodeOptions::default()).expect("encode failed");
	// The version is the u16 at bytes 4..6, right after the magic.
	data[4] = 0xFE;
	data[5] = 0xCA;
	let result = decode_frames(&data);
	assert!(matches!(result, Err(DecodeError::UnsupportedVersion(_))));
}

#[test]
fn unexpected_eof_msg_header() {
	let data = encode_frames(&[frame_without_columns()], &EncodeOptions::default()).expect("encode failed");
	for i in 1..16 {
		let result = decode_frames(&data[..i]);
		assert!(matches!(result, Err(DecodeError::UnexpectedEof { .. })));
	}
}

#[test]
fn metadata_combinations() {
	// Each metadata array is independently present, so the flag byte has to be read per array
	// rather than as all-or-nothing.
	let frame1 = frame_of(vec![("v", data(ValueType::Int32, vec![10].into_iter().map(Value::Int32)))]);
	let frame1 = with_system(frame1, SystemColumn::RowNumbers, vec![Value::Uint64(1)]);
	round_trip(frame1);

	let frame2 = frame_of(vec![("v", data(ValueType::Int32, vec![10].into_iter().map(Value::Int32)))]);
	let frame2 = with_system(frame2, SystemColumn::CreatedAt, datetimes(&[100]));
	let frame2 = with_system(frame2, SystemColumn::UpdatedAt, datetimes(&[200]));
	let frame2 = with_system(frame2, SystemColumn::Time, datetimes(&[300]));
	round_trip(frame2);
}

#[test]
fn empty_column_name() {
	let frame = frame_of(vec![("", data(ValueType::Int32, vec![1, 2, 3].into_iter().map(Value::Int32)))]);
	round_trip(frame);
}

#[test]
fn mixed_types_frame() {
	let frame = frame_of(vec![
		("id", data(ValueType::Int64, vec![1, 2, 3].into_iter().map(Value::Int64))),
		(
			"name",
			data(
				ValueType::Utf8,
				vec![
					"alice".to_string(),
					"bob".to_string(),
					"charlie".to_string(),
				].into_iter().map(Value::Utf8),
			),
		),
		("active", data(ValueType::Bool, vec![true, false, true].into_iter().map(Value::Bool))),
		(
			"email",
			optional(
				data(
					ValueType::Utf8,
					vec![
						"a@b.com".to_string(),
						"".to_string(),
						"c@d.com".to_string(),
					].into_iter().map(Value::Utf8),
				),
				&[true, false, true],
			),
		),
	]);
	round_trip(frame);
}

#[test]
fn heuristics_threshold_small_columns() {
	// Below Rows::MIN the heuristic refuses every compressed encoding, since the per-encoding
	// overhead would exceed the saving.
	let values: Vec<i32> = (1..=3).collect();
	let frame = frame_of(vec![("small", data(ValueType::Int32, values.into_iter().map(Value::Int32)))]);
	let encoded = encode_frames(&[frame], &EncodeOptions::default()).expect("encode failed");
	// Byte 29 is the first column's encoding byte: msg header 16 + frame header 12 + type code 1.
	assert_eq!(encoded[29], Encoding::Plain as u8);
}

#[test]
fn compression_none_forces_plain() {
	let values: Vec<i32> = (1..=500).collect();
	let frame = frame_of(vec![("seq", data(ValueType::Int32, values.into_iter().map(Value::Int32)))]);
	let encoded = encode_frames(from_ref(&frame), &EncodeOptions::none()).expect("encode failed");
	// A sequence this regular would delta-encode to a fraction of its size, so exceeding the raw
	// 500 * 4 bytes proves compression really was disabled.
	assert!(encoded.len() > 2000, "expected plain (no compression), got {} bytes", encoded.len());
	let decoded = decode_frames(&encoded).expect("decode failed");
	assert_eq!(decoded.len(), 1);
	assert_frame_eq(&frame, &decoded[0]);
}

#[test]
fn compression_max_round_trip() {
	let values: Vec<i32> = (1..=500).collect();
	let frame = frame_of(vec![("seq", data(ValueType::Int32, values.into_iter().map(Value::Int32)))]);
	let encoded = encode_frames(from_ref(&frame), &EncodeOptions::max()).expect("encode failed");
	let decoded = decode_frames(&encoded).expect("decode failed");
	assert_eq!(decoded.len(), 1);
	assert_frame_eq(&frame, &decoded[0]);
}

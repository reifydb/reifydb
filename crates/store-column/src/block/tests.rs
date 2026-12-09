// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::Value;

use super::*;
use crate::native::ColumnWriter;

fn int32_array(values: &[i32]) -> ArrayRef {
	let mut writer = ColumnWriter::new(&FieldType::from(ValueType::Int32));
	for value in values {
		writer.append_value(Value::Int32(*value)).unwrap();
	}
	writer.finish()
}

fn chunked_int32(parts: &[&[i32]]) -> ColumnChunks {
	let chunks = parts.iter().map(|p| int32_array(p)).collect();
	ColumnChunks::new(ValueType::Int32, false, FieldType::from(ValueType::Int32), chunks)
}

#[test]
fn iter_range_chunks_single_chunk_covers_range() {
	let ch = chunked_int32(&[&[1, 2, 3, 4, 5]]);
	assert_eq!(ch.iter_range_chunks(1, 4), vec![(0, 1, 4)]);
}

#[test]
fn iter_range_chunks_spans_two_chunks() {
	let ch = chunked_int32(&[&[1, 2, 3], &[4, 5, 6]]);
	assert_eq!(ch.iter_range_chunks(2, 5), vec![(0, 2, 3), (1, 0, 2)]);
}

#[test]
fn iter_range_chunks_skips_chunks_outside_range() {
	let ch = chunked_int32(&[&[1, 2], &[3, 4], &[5, 6]]);
	assert_eq!(ch.iter_range_chunks(2, 4), vec![(1, 0, 2)]);
}

#[test]
fn iter_range_chunks_empty_range_yields_nothing() {
	let ch = chunked_int32(&[&[1, 2, 3]]);
	assert!(ch.iter_range_chunks(2, 2).is_empty());
}

#[test]
fn iter_range_chunks_full_block_walks_every_chunk() {
	let ch = chunked_int32(&[&[1, 2], &[3, 4, 5], &[6]]);
	assert_eq!(ch.iter_range_chunks(0, 6), vec![(0, 0, 2), (1, 0, 3), (2, 0, 1)]);
}

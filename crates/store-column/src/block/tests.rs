// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::Value;

use super::*;
use crate::{
	native::{ColumnWriter, column_values},
	session::new_session,
};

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

fn block_with_columns(named: &[(&str, &[&[i32]])]) -> BlockData {
	let schema: Schema = Arc::new(named.iter().map(|(n, _)| ((*n).to_string(), ValueType::Int32, false)).collect());
	let cols = named.iter().map(|(_, parts)| chunked_int32(parts)).collect();
	BlockData::new(schema, cols)
}

#[test]
fn view_range_empty_window_yields_empty_per_column() {
	let data = block_with_columns(&[("a", &[&[1, 2, 3]])]);
	let view = data.view_range(2, 2).unwrap();
	assert_eq!(view.len(), 0);
	assert_eq!(view.columns[0].chunks.len(), 0);
}

#[test]
fn view_range_spanning_chunks_preserves_total_length() {
	let data = block_with_columns(&[("a", &[&[10, 20, 30], &[40, 50], &[60, 70, 80, 90]])]);
	let view = data.view_range(2, 7).unwrap();
	assert_eq!(view.len(), 5);
	assert_eq!(view.schema.len(), 1);
	assert_eq!(view.columns[0].chunks.len(), 3);
	let vals: Vec<String> =
		(0..view.columns[0].len()).map(|i| view.columns[0].chunks_value_at(i).to_string()).collect();
	assert_eq!(vals, vec!["30", "40", "50", "60", "70"]);
}

#[test]
fn view_range_multi_column_aligns_per_column_lengths() {
	let data = block_with_columns(&[("a", &[&[1, 2, 3, 4, 5]]), ("b", &[&[10, 20], &[30, 40, 50]])]);
	let view = data.view_range(1, 4).unwrap();
	assert_eq!(view.len(), 3);
	assert_eq!(view.columns[0].len(), 3);
	assert_eq!(view.columns[1].len(), 3);
}

impl ColumnChunks {
	fn chunks_value_at(&self, mut idx: usize) -> Value {
		for chunk in &self.chunks {
			if idx < chunk.len() {
				return column_values(chunk, &self.field_type, &new_session()).unwrap().swap_remove(idx);
			}
			idx -= chunk.len();
		}
		panic!("out of range");
	}
}

#[test]
fn view_range_keeps_the_block_encoding() {
	let header = BlockEncodingHeader {
		name: "delta".to_string(),
		version: 1,
		config: vec![7],
		user: vec![BlockUserColumn {
			name: "c".to_string(),
			ty: ValueType::Int32,
			nullable: false,
			field_type: FieldType::from(ValueType::Int32),
		}],
	};
	let data = BlockData::new(
		Arc::new(vec![("c".to_string(), ValueType::Int32, false)]),
		vec![chunked_int32(&[&[1, 2, 3], &[4, 5]])],
	)
	.with_block_encoding(Some(header.clone()));
	assert_eq!(data.view_range(1, 4).unwrap().block_encoding, Some(header));
}

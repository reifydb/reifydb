// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{path::Path, sync::Arc};

use reifydb_model::value::stats::ValueRange;
use reifydb_runtime::io::fs::{Create, Len, Open, Pread, Pwrite, memory::MemoryFs};
use reifydb_store_column::{
	block::{BlockData, CHUNK_ROWS, ColumnChunks},
	compress::Compressor,
	native::{ColumnWriter, column_values},
	persist::{BlockHandle, serialize_block},
	session::new_session,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, field::FieldType},
};

const ROWS: i64 = 20_000;

fn column(compressor: &Compressor, ty: ValueType, values: impl IntoIterator<Item = Value>) -> ColumnChunks {
	let field_type = FieldType::from(ty.clone());
	let mut writer = ColumnWriter::new(&field_type);
	for value in values {
		writer.append_value(value).unwrap();
	}
	compressor.compress(ty, field_type, writer.finish()).unwrap()
}

fn handle(data: &BlockData) -> BlockHandle<impl Pread + Len + use<>> {
	let session = new_session();
	let bytes = serialize_block(data, &session).unwrap();
	let fs = MemoryFs::new();
	let path = Path::new("/chunked.borg");
	fs.create(path, bytes.len() as u64).unwrap().pwrite(0, &bytes).unwrap();
	BlockHandle::open(fs.open(path).unwrap(), session).unwrap()
}

#[test]
fn a_column_of_twenty_thousand_rows_seals_into_three_aligned_chunks_with_their_own_ranges() {
	// Every column must split at exactly the same 8,192-row edges, otherwise a chunk splits a row.
	assert_eq!(CHUNK_ROWS, 8_192);
	let compressor = Compressor::new(new_session());
	let keys = column(&compressor, ValueType::Int64, (0..ROWS).map(Value::Int64));
	let texts = column(&compressor, ValueType::Utf8, (0..ROWS).map(|n| Value::Utf8(format!("t{n:05}"))));
	assert_eq!(keys.chunks.iter().map(|chunk| chunk.len()).collect::<Vec<_>>(), vec![8_192, 8_192, 3_616]);
	let schema =
		Arc::new(vec![("k".to_string(), ValueType::Int64, false), ("t".to_string(), ValueType::Utf8, false)]);
	let handle = handle(&BlockData::new(schema, vec![keys, texts]));
	let edges = [0..8_192, 8_192..16_384, 16_384..20_000];
	let ranged = |min: Value, max: Value| {
		Some(ValueRange {
			min,
			max,
		})
	};
	let keys = handle.find_chunk_stats("k").unwrap();
	let texts = handle.find_chunk_stats("t").unwrap();
	assert_eq!(keys.iter().map(|chunk| chunk.rows.clone()).collect::<Vec<_>>(), edges);
	assert_eq!(texts.iter().map(|chunk| chunk.rows.clone()).collect::<Vec<_>>(), edges);
	for (chunk, rows) in keys.iter().zip(edges.clone()) {
		let (first, last) = (rows.start as i64, rows.end as i64 - 1);
		assert_eq!(chunk.range.cloned(), ranged(Value::Int64(first), Value::Int64(last)), "k {rows:?}");
	}
	for (chunk, rows) in texts.iter().zip(edges.clone()) {
		let (first, last) = (format!("t{:05}", rows.start), format!("t{:05}", rows.end - 1));
		assert_eq!(chunk.range.cloned(), ranged(Value::Utf8(first), Value::Utf8(last)), "t {rows:?}");
	}
	for rows in edges {
		let read = handle.plan_rows(None, rows.clone()).unwrap();
		assert_eq!(read.len(), 2, "rows {rows:?} must touch exactly one chunk of each column");
		let data = handle.read_rows(Some(&["k"]), rows.clone()).unwrap();
		let field_type = FieldType::from(ValueType::Int64);
		let read: Vec<Value> = data.columns[0]
			.chunks
			.iter()
			.flat_map(|chunk| column_values(chunk, &field_type, &new_session()).unwrap())
			.collect();
		let want: Vec<Value> = (rows.start as i64..rows.end as i64).map(Value::Int64).collect();
		assert_eq!(read, want, "chunk {rows:?} must read back alone");
	}
}

#[test]
fn an_empty_column_still_seals_into_one_empty_chunk() {
	// An empty column must still write exactly one chunk, otherwise its block has no dtype to read back.
	let compressor = Compressor::new(new_session());
	let empty = column(&compressor, ValueType::Int64, Vec::<Value>::new());
	assert_eq!(empty.chunks.len(), 1);
	assert_eq!(empty.len(), 0);
}

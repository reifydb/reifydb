// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	dictionary::{DictionaryEntryId, DictionaryId},
	row_number::RowNumber,
	system_columns::SystemColumn,
	value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
};
use vortex_array::ArrayRef as VortexArrayRef;

use super::*;
use crate::{
	block::{BlockData, ColumnChunks},
	native::{ColumnWriter, with_nullable},
	session::new_session,
};

fn field_type(ty: ValueType, nullable: bool) -> FieldType {
	with_nullable(FieldType::from(ty), nullable)
}

fn array(ty: ValueType, nullable: bool, values: Vec<Value>) -> VortexArrayRef {
	let mut writer = ColumnWriter::new(&field_type(ty, nullable));
	for value in values {
		writer.append_value(value).unwrap();
	}
	writer.finish()
}

fn single(ty: ValueType, values: Vec<Value>) -> ColumnChunks {
	ColumnChunks::new(ty.clone(), false, field_type(ty.clone(), false), vec![array(ty, false, values)])
}

fn multi(ty: ValueType, nullable: bool, parts: Vec<Vec<Value>>) -> ColumnChunks {
	let chunks = parts.into_iter().map(|part| array(ty.clone(), nullable, part)).collect();
	ColumnChunks::new(ty.clone(), nullable, field_type(ty, nullable), chunks)
}

fn int32s(values: &[i32]) -> Vec<Value> {
	values.iter().map(|value| Value::Int32(*value)).collect()
}

fn system_chunked(rows: usize) -> Vec<((String, ValueType, bool), ColumnChunks)> {
	let row_numbers: Vec<Value> = (0..rows as u64).map(Value::Uint64).collect();
	let ts = vec![Value::DateTime(DateTime::default()); rows];
	let row_number_chunk = single(ValueType::Uint64, row_numbers);
	let created_chunk = single(ValueType::DateTime, ts.clone());
	let updated_chunk = single(ValueType::DateTime, ts.clone());
	let time_chunk = single(ValueType::DateTime, ts);
	vec![
		((SystemColumn::RowNumbers.name().to_string(), ValueType::Uint64, false), row_number_chunk),
		((SystemColumn::CreatedAt.name().to_string(), ValueType::DateTime, false), created_chunk),
		((SystemColumn::UpdatedAt.name().to_string(), ValueType::DateTime, false), updated_chunk),
		((SystemColumn::Time.name().to_string(), ValueType::DateTime, false), time_chunk),
	]
}

fn mk_block(rows: usize) -> Arc<BlockData> {
	let chunked_a = single(ValueType::Int32, (0..rows as i32).map(Value::Int32).collect());
	let chunked_b = single(ValueType::Utf8, (0..rows).map(|i| Value::Utf8(format!("row-{i}"))).collect());

	let mut schema_entries: Vec<(String, ValueType, bool)> =
		vec![("a".to_string(), ValueType::Int32, false), ("b".to_string(), ValueType::Utf8, false)];
	let mut chunks: Vec<ColumnChunks> = vec![chunked_a, chunked_b];
	for (entry, chunk) in system_chunked(rows) {
		schema_entries.push(entry);
		chunks.push(chunk);
	}
	Arc::new(BlockData::new(Arc::new(schema_entries), chunks))
}

fn cell(layout: &RowLayout, row: &Row, name: &str) -> Value {
	row.overlay()[layout.position(name).unwrap()].clone()
}

fn row_numbers(layout: &RowLayout, batch: &[Row]) -> Vec<RowNumber> {
	batch.iter()
		.map(|row| match cell(layout, row, SystemColumn::RowNumbers.name()) {
			Value::Uint64(number) => RowNumber(number),
			other => panic!("row number cell holds {other:?}"),
		})
		.collect()
}

#[test]
fn reader_returns_none_for_empty_block() {
	let data = mk_block(0);
	let mut reader = BlockReader::new(data, 4, new_session());
	assert!(reader.next().is_none());
}

#[test]
fn reader_emits_batches_matching_batch_size() {
	let data = mk_block(5);
	let layout = data.layout().unwrap();
	let mut reader = BlockReader::new(data, 2, new_session());

	let batch = reader.next().expect("first batch").unwrap();
	assert_eq!(batch.len(), 2);
	assert_eq!(row_numbers(&layout, &batch)[0], RowNumber(0));
	assert_eq!(row_numbers(&layout, &batch)[1], RowNumber(1));

	assert_eq!(cell(&layout, &batch[0], "a").to_string(), "0");
	assert_eq!(cell(&layout, &batch[1], "a").to_string(), "1");

	assert_eq!(cell(&layout, &batch[0], "b").to_string(), "row-0");

	let batch = reader.next().expect("second batch").unwrap();
	assert_eq!(batch.len(), 2);
	assert_eq!(row_numbers(&layout, &batch)[0], RowNumber(2));

	let batch = reader.next().expect("final partial batch").unwrap();
	assert_eq!(batch.len(), 1);
	assert_eq!(row_numbers(&layout, &batch)[0], RowNumber(4));
	assert_eq!(cell(&layout, &batch[0], "a").to_string(), "4");

	assert!(reader.next().is_none());
}

fn mk_chunked_block(parts: &[&[i32]]) -> Arc<BlockData> {
	let total_rows: usize = parts.iter().map(|p| p.len()).sum();
	let chunked_a = multi(ValueType::Int32, false, parts.iter().map(|p| int32s(p)).collect());
	let mut schema_entries: Vec<(String, ValueType, bool)> = vec![("a".to_string(), ValueType::Int32, false)];
	let mut all_chunks: Vec<ColumnChunks> = vec![chunked_a];
	for (entry, chunk) in system_chunked(total_rows) {
		schema_entries.push(entry);
		all_chunks.push(chunk);
	}
	Arc::new(BlockData::new(Arc::new(schema_entries), all_chunks))
}

#[test]
fn reader_handles_multi_chunk_column() {
	let data = mk_chunked_block(&[&[10, 20, 30], &[40, 50], &[60, 70, 80, 90]]);
	assert_eq!(data.len(), 9);
	let layout = data.layout().unwrap();
	let mut reader = BlockReader::new(data, 100, new_session());

	let batch = reader.next().unwrap().unwrap();
	assert_eq!(batch.len(), 9);
	let actual: Vec<String> = batch.iter().map(|row| cell(&layout, row, "a").to_string()).collect();
	assert_eq!(actual, vec!["10", "20", "30", "40", "50", "60", "70", "80", "90"]);
	assert!(reader.next().is_none());
}

#[test]
fn reader_batch_spans_chunk_boundary() {
	let data = mk_chunked_block(&[&[10, 20, 30], &[40, 50], &[60, 70, 80, 90]]);
	let layout = data.layout().unwrap();
	let mut reader = BlockReader::new(data, 4, new_session());

	let b0 = reader.next().unwrap().unwrap();
	assert_eq!(b0.len(), 4);
	let v0: Vec<String> = b0.iter().map(|row| cell(&layout, row, "a").to_string()).collect();
	assert_eq!(v0, vec!["10", "20", "30", "40"]);

	let b1 = reader.next().unwrap().unwrap();
	assert_eq!(b1.len(), 4);
	let v1: Vec<String> = b1.iter().map(|row| cell(&layout, row, "a").to_string()).collect();
	assert_eq!(v1, vec!["50", "60", "70", "80"]);

	let b2 = reader.next().unwrap().unwrap();
	assert_eq!(b2.len(), 1);
	assert_eq!(cell(&layout, &b2[0], "a").to_string(), "90");
	assert!(reader.next().is_none());
}

#[test]
fn reader_batch_starts_mid_chunk() {
	let data = mk_chunked_block(&[&[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]]);
	let layout = data.layout().unwrap();
	let mut reader = BlockReader::new(data, 3, new_session());

	let b0 = reader.next().unwrap().unwrap();
	assert_eq!(b0.len(), 3);
	let b1 = reader.next().unwrap().unwrap();
	assert_eq!(b1.len(), 3);
	assert_eq!(cell(&layout, &b1[0], "a").to_string(), "4");
	assert_eq!(cell(&layout, &b1[2], "a").to_string(), "6");
}

#[test]
fn a_read_dictionary_column_keeps_its_dictionary_id() {
	// A layout that drops the dictionary id would leave readers unable to resolve the entries back to values.
	let d_field_type = FieldType {
		dictionary_id: Some(DictionaryId(42)),
		..field_type(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)), false)
	};
	let mut writer = ColumnWriter::new(&d_field_type);
	for entry in [DictionaryEntryId::U32(1), DictionaryEntryId::U32(2), DictionaryEntryId::U32(3)] {
		writer.append_value(Value::dictionary_id(entry, TypeSpec::bare(ValueType::Utf8))).unwrap();
	}
	let d_col = ColumnChunks::new(
		ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
		false,
		d_field_type,
		vec![writer.finish()],
	);
	let a_col = single(ValueType::Int32, int32s(&[0, 1, 2]));
	let mut schema_entries: Vec<(String, ValueType, bool)> = vec![
		("a".to_string(), ValueType::Int32, false),
		("d".to_string(), ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)), false),
	];
	let mut block_chunks: Vec<ColumnChunks> = vec![a_col, d_col];
	for (entry, chunk) in system_chunked(3) {
		schema_entries.push(entry);
		block_chunks.push(chunk);
	}
	let data = Arc::new(BlockData::new(Arc::new(schema_entries), block_chunks));
	let layout = data.layout().unwrap();
	let mut reader = BlockReader::new(data, 100, new_session());

	let batch = reader.next().expect("batch").unwrap();
	assert_eq!(batch.len(), 3);
	let d_column = layout.columns().iter().find(|column| column.name == "d").unwrap();
	assert_eq!(d_column.field_type.dictionary_id, Some(DictionaryId(42)));
	assert_eq!(
		cell(&layout, &batch[0], "d"),
		Value::dictionary_id(DictionaryEntryId::U32(1), TypeSpec::bare(ValueType::Utf8))
	);
	assert_eq!(
		cell(&layout, &batch[2], "d"),
		Value::dictionary_id(DictionaryEntryId::U32(3), TypeSpec::bare(ValueType::Utf8))
	);
	assert!(reader.next().is_none());
}

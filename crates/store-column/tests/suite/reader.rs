// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_store_column::{
	block::{BlockData, ColumnChunks},
	compress::Compressor,
	native::{ColumnWriter, with_nullable},
	reader::BlockReader,
	session::new_session,
};
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	system_columns::SystemColumn,
	value_type::{ValueType, field::FieldType},
};

const ROWS: usize = 10_007;
const BATCH: usize = 1_024;

fn row_number(i: usize) -> u64 {
	i as u64 * 3 + 1
}

fn created_at(i: usize) -> DateTime {
	DateTime::from_nanos(1_700_000_000_000_000_000 + i as i64 * 1_000)
}

fn updated_at(i: usize) -> DateTime {
	DateTime::from_nanos(1_700_000_000_000_000_000 + i as i64 * 1_000 + 500)
}

fn time(i: usize) -> DateTime {
	DateTime::from_nanos(1_600_000_000_000_000_000 + i as i64 * 7)
}

fn commit_version(i: usize) -> u64 {
	10_000 + i as u64 / 3
}

fn value(i: usize) -> i32 {
	i as i32 * 17 - 50_000
}

fn label(i: usize) -> String {
	format!("row-{i}-{}", "q".repeat(i % 7))
}

fn defined(i: usize) -> bool {
	i % 4 != 3
}

fn maybe(i: usize) -> Value {
	if defined(i) {
		Value::Int32(-value(i))
	} else {
		Value::None {
			inner: ValueType::Int32,
		}
	}
}

fn cells(layout: &RowLayout, batch: &[Row], name: &str) -> Vec<Value> {
	let index = layout.position(name).unwrap_or_else(|| panic!("{name} column"));
	batch.iter().map(|row| row.overlay()[index].clone()).collect()
}

fn schema() -> Vec<(String, ValueType, bool)> {
	vec![
		(SystemColumn::RowNumbers.name().to_string(), ValueType::Uint64, false),
		("value".to_string(), ValueType::Int32, false),
		(SystemColumn::CreatedAt.name().to_string(), ValueType::DateTime, false),
		("label".to_string(), ValueType::Utf8, false),
		(SystemColumn::UpdatedAt.name().to_string(), ValueType::DateTime, false),
		("maybe".to_string(), ValueType::Int32, true),
		(SystemColumn::Time.name().to_string(), ValueType::DateTime, false),
		(SystemColumn::CommitVersion.name().to_string(), ValueType::Uint64, false),
	]
}

fn fixture(bounds: &[usize]) -> Arc<BlockData> {
	let schema = schema();
	let compressor = Compressor::new(new_session());
	let mut per_column: Vec<Option<ColumnChunks>> = vec![None; schema.len()];
	for window in bounds.windows(2) {
		let rows = window[0]..window[1];
		let buffers: [Vec<Value>; 8] = [
			rows.clone().map(|i| Value::Uint64(row_number(i))).collect(),
			rows.clone().map(|i| Value::Int32(value(i))).collect(),
			rows.clone().map(|i| Value::DateTime(created_at(i))).collect(),
			rows.clone().map(|i| Value::Utf8(label(i))).collect(),
			rows.clone().map(|i| Value::DateTime(updated_at(i))).collect(),
			rows.clone().map(maybe).collect(),
			rows.clone().map(|i| Value::DateTime(time(i))).collect(),
			rows.clone().map(|i| Value::Uint64(commit_version(i))).collect(),
		];
		for ((slot, buffer), (_, ty, nullable)) in per_column.iter_mut().zip(buffers).zip(&schema) {
			let field_type = with_nullable(FieldType::from(ty.clone()), *nullable);
			let mut writer = ColumnWriter::new(&field_type);
			for cell in buffer {
				writer.append_value(cell).unwrap();
			}
			let compressed = compressor.compress(ty.clone(), field_type, writer.finish()).unwrap();
			match slot {
				None => *slot = Some(compressed),
				Some(column) => column.chunks.extend(compressed.chunks),
			}
		}
	}
	let columns = per_column.into_iter().map(|c| c.expect("fixture has rows")).collect();
	Arc::new(BlockData::new(Arc::new(schema), columns))
}

#[track_caller]
fn assert_batch_rows(layout: &RowLayout, batch: &[Row], start: usize, end: usize) {
	let rows = start..end;
	assert_eq!(batch.len(), end - start, "batch {start}..{end}");
	let user = layout.columns().iter().filter(|column| SystemColumn::from_name(&column.name).is_none()).count();
	assert_eq!(user, 3, "system columns must never surface as user columns");
	let expected: Vec<Value> = rows.clone().map(|i| Value::Uint64(row_number(i))).collect();
	assert_eq!(cells(layout, batch, SystemColumn::RowNumbers.name()), expected, "row numbers {start}..{end}");
	assert_eq!(
		cells(layout, batch, SystemColumn::CreatedAt.name()),
		rows.clone().map(|i| Value::DateTime(created_at(i))).collect::<Vec<_>>()
	);
	assert_eq!(
		cells(layout, batch, SystemColumn::UpdatedAt.name()),
		rows.clone().map(|i| Value::DateTime(updated_at(i))).collect::<Vec<_>>()
	);
	assert_eq!(
		cells(layout, batch, SystemColumn::Time.name()),
		rows.clone().map(|i| Value::DateTime(time(i))).collect::<Vec<_>>()
	);
	assert_eq!(
		cells(layout, batch, SystemColumn::CommitVersion.name()),
		rows.clone().map(|i| Value::Uint64(commit_version(i))).collect::<Vec<_>>()
	);

	assert_eq!(cells(layout, batch, "value"), rows.clone().map(|i| Value::Int32(value(i))).collect::<Vec<_>>());
	let labels = cells(layout, batch, "label");
	let maybes = cells(layout, batch, "maybe");
	assert_eq!(labels.len(), end - start);
	assert_eq!(maybes.len(), end - start);
	for (offset, row) in rows.enumerate() {
		assert_eq!(labels[offset], Value::Utf8(label(row)), "label row {row}");
		assert_eq!(maybes[offset], maybe(row), "maybe row {row}");
	}
}

fn scan(data: &Arc<BlockData>, mut check: impl FnMut(&RowLayout, &[Row], usize, usize)) {
	let layout = data.layout().unwrap();
	let mut start = 0usize;
	let mut batches = 0usize;
	for batch in BlockReader::new(Arc::clone(data), BATCH, new_session()) {
		let batch = batch.expect("scan batch");
		let end = (start + BATCH).min(ROWS);
		assert_batch_rows(&layout, &batch, start, end);
		check(&layout, &batch, start, end);
		start = end;
		batches += 1;
	}
	assert_eq!(start, ROWS, "every row must be scanned exactly once");
	assert_eq!(batches, ROWS.div_ceil(BATCH), "a short final batch must still be emitted");
}

#[test]
fn a_second_scan_over_the_same_block_reads_identical_rows() {
	// A scan that mutated the shared block would make the rescan read different rows.
	let data = fixture(&[0, 5_000, ROWS]);
	let mut first = Vec::new();
	scan(&data, |layout, batch, _, _| first.push(cells(layout, batch, "value")));
	let mut second = Vec::new();
	scan(&data, |layout, batch, _, _| second.push(cells(layout, batch, "value")));
	assert_eq!(first, second, "a rescan must read exactly the rows of the first scan");
}

#[test]
fn a_batch_keeps_its_rows_after_the_block_is_dropped() {
	// A batch borrowing block memory would read freed rows once the block is dropped.
	let data = fixture(&[0, ROWS]);
	let layout = data.layout().unwrap();
	let mut reader = BlockReader::new(Arc::clone(&data), BATCH, new_session());
	let batch = reader.next().unwrap().unwrap();
	let second = reader.next().unwrap().unwrap();
	drop(reader);
	drop(data);
	assert_batch_rows(&layout, &batch, 0, BATCH);
	assert_batch_rows(&layout, &second, BATCH, 2 * BATCH);
}

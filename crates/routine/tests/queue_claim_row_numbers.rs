// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use reifydb_routine_abi::value_call::collect_batch;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::value::{
	Value,
	row_number::RowNumber,
	system_columns::{SystemColumn, row_numbers, system_column},
};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {} }");
	t
}

fn claim(t: &TestEngine, count_max: usize) -> Frame {
	let frames =
		t.command(&format!(r#"CALL queue::claim("w1", "test::jobs", {count_max}, duration::seconds(60))"#));
	frames.into_iter().next().expect("claim must always return a frame")
}

fn items(frame: &Frame) -> Vec<u64> {
	let column = frame_column(&frame, "item").unwrap().expect("claim must return an item column");
	(0..frame.row_count())
		.map(|i| match column.get_value(i) {
			Value::Uint64(n) => n,
			other => panic!("item must be Uint64, got {other:?}"),
		})
		.collect()
}

#[test]
fn an_empty_claim_still_carries_the_row_number_column() {
	// Without the claim's own row-number column an empty claim would lose its schema slot and differ from a full
	// one.
	let t = engine();
	let frame = claim(&t, 5);
	assert_eq!(frame.row_count(), 0, "nothing is enqueued, so nothing is claimed");
	assert!(
		system_column(&*Box::leak(Box::new(batch_from_frame(&frame))), SystemColumn::RowNumbers).is_some(),
		"an empty claim must still carry the row-number system column"
	);
	assert!(row_numbers(&*Box::leak(Box::new(batch_from_frame(&frame)))).unwrap().is_empty(), "an empty claim holds no row numbers");
}

#[test]
fn claimed_rows_are_numbered_by_their_item_ids_not_by_position() {
	// If the caller numbered the rows 1..n instead, a second claim would hand back row numbers that name other
	// items.
	let t = engine();
	for id in 1..=4 {
		t.command(&format!("INSERT test::jobs [{{ id: {id} }}]"));
	}
	let first = claim(&t, 2);
	assert_eq!(first.row_count(), 2, "the first claim takes the two oldest items");
	let second = claim(&t, 2);
	let claimed = items(&second);
	assert_eq!(claimed.len(), 2, "the second claim takes the next two items");
	assert!(
		claimed.iter().all(|item| *item > 2),
		"the second claim must take items past the first two: {claimed:?}"
	);
	let numbers: Vec<u64> = row_numbers(&*Box::leak(Box::new(batch_from_frame(&second)))).unwrap().iter().map(|RowNumber(n)| *n).collect();
	assert_eq!(numbers, claimed, "the row numbers must be the claimed item ids");
	assert_ne!(numbers, vec![1, 2], "the row numbers must not be the positional fallback");
}

fn batch_from_frame(frame: &Frame) -> RecordBatch {
	collect_batch(&frame.layout, &frame.rows).unwrap()
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}

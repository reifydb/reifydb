// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use reifydb_routine_abi::value_call::{collect_batch, split_batch};
use std::sync::Arc;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use reifydb_core::value::{batch::batch, column::factory};
use reifydb_value::value::Value;

use super::*;

fn frame_with_op(op: DiffType, id: i32) -> Frame {
	frame_from_batch(batch(vec![factory::int32("id", [id])]).expect("an int32 column forms a batch")).with_op(op)
}

#[test]
fn derives_op_per_frame_and_keeps_every_user_column() {
	// A batch subscription entry can concatenate frames of different ops. Each frame must keep its
	// own kind rather than all inheriting the first frame's op, and the op must no longer
	// occupy a column - a user table with a column named `_op` used to collide with it.
	let changes = frames_to_changes(vec![
		frame_with_op(DiffType::Insert, 10),
		frame_with_op(DiffType::Update, 11),
		frame_with_op(DiffType::Remove, 12),
	]);

	assert_eq!(changes.len(), 3);
	assert_eq!(changes[0].kind, ChangeKind::Insert);
	assert_eq!(changes[1].kind, ChangeKind::Update);
	assert_eq!(changes[2].kind, ChangeKind::Remove);

	for (change, expected_id) in changes.iter().zip([10, 11, 12]) {
		assert_eq!(
			Box::leak(Box::new(batch_from_frame(&change.frame))).num_columns(),
			1,
			"the op must ride the frame, so it must not add a column"
		);
		let id = frame_column(&change.frame, "id").expect("the id column reads").expect("id column preserved");
		assert_eq!(id.get_value(0), Value::Int32(expected_id));
	}
}

#[test]
fn frame_without_op_defaults_to_insert() {
	// Hydration and any non-subscription frame arrive with no op set; treating them as
	// inserts is what a subscriber needs to seed its initial state.
	let changes = frames_to_changes(vec![frame_from_batch(
		batch(vec![factory::int32("id", [1])]).expect("an int32 column forms a batch"),
	)]);
	assert_eq!(changes[0].kind, ChangeKind::Insert);
}

fn frame_from_batch(batch: RecordBatch) -> Frame {
	let (layout, rows) = split_batch(&batch).unwrap();
	Frame {
		layout: Arc::new(layout),
		rows,
		op: None,
	}
}

fn batch_from_frame(frame: &Frame) -> RecordBatch {
	collect_batch(&frame.layout, &frame.rows).unwrap()
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}

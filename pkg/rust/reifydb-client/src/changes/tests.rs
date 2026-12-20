// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::frame::Frame;
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_testing::flow::rows::{layout_of, rows_of};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use super::*;

fn frame_with_op(op: DiffType, id: i32) -> Frame {
	int32_frame("id", id).with_op(op)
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
			change.frame.layout.columns().len(),
			1,
			"the op must ride the frame, so it must not add a column"
		);
		let id = frame_column(&change.frame, "id").expect("the id column reads").expect("id column preserved");
		assert_eq!(id[0].clone(), Value::Int32(expected_id));
	}
}

#[test]
fn frame_without_op_defaults_to_insert() {
	// Hydration and any non-subscription frame arrive with no op set; treating them as
	// inserts is what a subscriber needs to seed its initial state.
	let changes = frames_to_changes(vec![int32_frame("id", 1)]);
	assert_eq!(changes[0].kind, ChangeKind::Insert);
}

fn int32_frame(name: &str, value: i32) -> Frame {
	let layout = layout_of(&[(name, TypeSpec::bare(ValueType::Int32))]);
	let rows = rows_of(&layout, vec![vec![(name, Value::Int32(value))]]);
	Frame {
		layout: Arc::new(layout),
		rows,
		op: None,
	}
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<Vec<Value>>, ValueError> {
	let layout = rows_layout(&frame.layout, &frame.rows)?;
	let Some(column) = layout.columns().iter().find(|column| column.name == name) else {
		return Ok(None);
	};
	Ok(Some(frame.rows.iter().map(|row| row.value(column.slot)).collect()))
}

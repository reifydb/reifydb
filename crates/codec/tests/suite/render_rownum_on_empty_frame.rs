// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	frame::Frame,
	row::{layout::RowLayout, view::Row},
};
use reifydb_value::value::{
	Value,
	system_columns::SystemColumn,
	value_type::{ValueType, field::FieldType},
};
use smallvec::SmallVec;

fn rows(columns: Vec<(&str, ValueType, Vec<Value>)>) -> Frame {
	let len = columns.first().map_or(0, |(_, _, values)| values.len());
	let layout = RowLayout::overlay(columns.iter().map(|(name, value_type, _)| {
		(
			name.to_string(),
			FieldType {
				value_type: value_type.clone(),
				optional: false,
				bytes_max: None,
				dictionary_id: None,
				sumtype: None,
				none_only: false,
			},
		)
	}))
	.unwrap();
	let rows = (0..len)
		.map(|row| {
			Row::new(SmallVec::new(), columns.iter().map(|(_, _, values)| values[row].clone()).collect())
		})
		.collect();
	Frame {
		layout: Arc::new(layout),
		rows,
		op: None,
	}
}

fn take(mut frame: Frame, count: usize) -> Frame {
	frame.rows.truncate(count);
	frame
}

#[test]
fn a_frame_emptied_by_take_still_renders_the_rownum_column() {
	// Without the column, dropping the last row drops #rownum and the empty answer disagrees with the full one.
	let numbered = rows(vec![
		("x", ValueType::Int32, vec![Value::Int32(1), Value::Int32(2)]),
		(
			SystemColumn::RowNumbers.name(),
			SystemColumn::RowNumbers.ty(),
			vec![Value::Uint64(1), Value::Uint64(2)],
		),
	]);
	let frame = take(numbered, 0);

	assert!(frame.layout.position(SystemColumn::RowNumbers.name()).is_some());
	let rendered = frame.to_string();
	assert!(rendered.contains("#rownum"), "an emptied frame must keep its #rownum header, got:\n{rendered}");
}

#[test]
fn a_frame_without_row_numbers_renders_no_rownum_column() {
	// Row numbers must not appear by default, or aggregates and dictionaries would grow a #rownum they never carry.
	let frame = rows(vec![("x", ValueType::Int32, vec![])]);

	assert!(frame.layout.position(SystemColumn::RowNumbers.name()).is_none());
	let rendered = frame.to_string();
	assert!(!rendered.contains("#rownum"), "a frame without row numbers must not render #rownum, got:\n{rendered}");
}

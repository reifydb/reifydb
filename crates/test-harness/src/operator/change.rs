// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, shape::RowShapeField};
use reifydb_core::interface::change::Change;
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_testing_chaos::operator::event::Row;
use reifydb_testing_sdk::builders::{
	TestChangeBuilder, TestOperatorRowBuilder, operator_layout, operator_values_layout,
};
use reifydb_value::{
	error::ValueError,
	value::{Value, diff_type::DiffType, row_number::RowNumber, value_type::ValueType},
};

fn ts_fields() -> Vec<RowShapeField> {
	vec![RowShapeField::unconstrained("timestamp", ValueType::Int64)]
}

pub fn window_layout() -> Result<RowLayout, ValueError> {
	operator_layout(ts_fields())
}

pub fn trigger_layout() -> Result<RowLayout, ValueError> {
	operator_values_layout([ValueType::Int64])
}

pub fn ts_row(row_number: u64, timestamp: i64) -> Row {
	TestOperatorRowBuilder::new(RowNumber(row_number))
		.with_fields(ts_fields())
		.with_values(vec![Value::Int64(timestamp)])
		.build()
}

pub fn window_change(row_number: u64, timestamp: i64) -> Change {
	TestChangeBuilder::new().insert(ts_row(row_number, timestamp)).build()
}

pub fn trigger() -> Change {
	TestChangeBuilder::new().insert_row(1u64, vec![Value::Int64(0)]).build()
}

pub fn row_ints(layout: &RowLayout, change: &Change) -> Vec<i64> {
	let rows = change.diffs[0].post().expect("emitted diff has post rows");
	assert_eq!(rows.len(), 1, "expected exactly one emitted row");
	let layout = rows_layout(layout, rows).expect("the emitted rows read through the output layout");
	layout.user_columns()
		.map(|column| rows[0].value(column.slot))
		.map(|v| match v {
			Value::Int64(n) => n,
			other => panic!("expected Int64 emitted value, got {other:?}"),
		})
		.collect()
}

pub fn diff_kind(change: &Change) -> DiffType {
	change.diffs[0].kind()
}

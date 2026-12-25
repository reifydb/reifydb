// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::flow::rows::{layout_of, rows_of};
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	system_columns::SystemColumn,
	value_type::{ValueType, type_spec::TypeSpec},
};

use super::*;

fn winner(system: &[(SystemColumn, [Value; 2])], pick: &JoinPick) -> Result<Option<usize>, ValueError> {
	let mut columns = vec![("v", TypeSpec::bare(ValueType::Int64))];
	columns.extend(system.iter().map(|(column, _)| (column.name(), TypeSpec::bare(column.ty()))));
	let layout = layout_of(&columns);
	let rows = [10, 20].into_iter().enumerate().map(|(index, v)| {
		let mut row = vec![("v", Value::Int64(v))];
		row.extend(system.iter().map(|(column, values)| (column.name(), values[index].clone())));
		row
	});
	let rows = rows_of(&layout, rows.collect());
	let rows: Vec<&Row> = rows.iter().collect();
	BoundPick::bind(&layout, pick, "b")?.winner(&rows)
}

fn at(nanos: i64) -> Value {
	Value::DateTime(DateTime::from_nanos(nanos))
}

#[test]
fn a_pick_by_time_without_a_time_column_is_refused() {
	// Falling back to the row order would hand back a guessed row as the latest one.
	let numbers = [(SystemColumn::RowNumbers, [Value::Uint64(1), Value::Uint64(2)])];
	for pick in [JoinPick::latest(), JoinPick::earliest()] {
		assert_eq!(winner(&numbers, &pick).unwrap_err().0.code, "JOIN_005");
	}
}

#[test]
fn a_row_whose_time_is_missing_is_refused_not_skipped() {
	// Skipping it can hide the newest row, so the join would quietly use an older one.
	let times = [(SystemColumn::Time, [at(1), Value::none_of(ValueType::DateTime)])];
	assert_eq!(winner(&times, &JoinPick::latest()).unwrap_err().0.code, "JOIN_005");
}

#[test]
fn a_tie_without_sequence_or_row_number_goes_by_position() {
	// Rows of an aggregate carry neither, and a tie must still pick exactly one row.
	let times = [(SystemColumn::Time, [at(5), at(5)])];
	assert_eq!(winner(&times, &JoinPick::latest()).unwrap(), Some(1));
	assert_eq!(winner(&times, &JoinPick::earliest()).unwrap(), Some(0));
}

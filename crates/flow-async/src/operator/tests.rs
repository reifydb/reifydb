// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Diff, Diffs},
	},
};
use reifydb_testing_flow::rows::{batch_of, layout_of, rows_of};
use reifydb_value::{
	factory::time::at_millis,
	value::{Value, value_type::ValueType},
};

use super::*;

fn columns(times: &[DateTime]) -> RecordBatch {
	let layout = layout_of(&[
		("v", ValueType::Int32),
		(SystemColumn::RowNumbers.name(), ValueType::Uint64),
		(SystemColumn::CreatedAt.name(), ValueType::DateTime),
		(SystemColumn::UpdatedAt.name(), ValueType::DateTime),
		(SystemColumn::Time.name(), ValueType::DateTime),
	]);
	let rows = times
		.iter()
		.enumerate()
		.map(|(i, at)| {
			vec![
				("v", Value::Int32(i as i32)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(i as u64 + 1)),
				(SystemColumn::CreatedAt.name(), Value::DateTime(at_millis(0))),
				(SystemColumn::UpdatedAt.name(), Value::DateTime(at_millis(0))),
				(SystemColumn::Time.name(), Value::DateTime(*at)),
			]
		})
		.collect();
	batch_of(&layout, &rows_of(&layout, rows))
}

fn change(diffs: Diffs) -> Change {
	Change::from_flow(OperatorId(1), ChangeVersion::from(CommitVersion(1)), diffs, at_millis(0))
}

#[test]
fn the_substrate_stamps_output_with_the_max_input_time() {
	let mut diffs = Diffs::new();
	diffs.push(Diff::insert(columns(&[at_millis(1_000), at_millis(9_000), at_millis(5_000)])));

	assert_eq!(latest_row_time(&[change(diffs)]).unwrap(), Some(at_millis(9_000)));
}

#[test]
fn the_max_spans_every_diff_in_the_batch() {
	let mut diffs = Diffs::new();
	diffs.push(Diff::insert(columns(&[at_millis(1_000)])));
	diffs.push(Diff::insert(columns(&[at_millis(12_000)])));
	diffs.push(Diff::insert(columns(&[at_millis(3_000)])));

	assert_eq!(latest_row_time(&[change(diffs)]).unwrap(), Some(at_millis(12_000)));
}

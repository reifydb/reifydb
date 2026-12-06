// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::UInt64Array;
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Diff, Diffs},
	},
	value::{batch::batch, column::factory::int32},
};
use reifydb_value::{factory::time::at_millis, value::container::temporal_array::datetime_array};

use super::*;

fn columns(times: &[DateTime]) -> RecordBatch {
	let timed = untimed_columns(times.len());
	with_system_column(timed, SystemColumn::Time, Arc::new(datetime_array(times.iter().copied()))).unwrap()
}

fn untimed_columns(n: usize) -> RecordBatch {
	let user = batch(vec![int32("v", 0..n as i32)]).unwrap();
	let system: [(SystemColumn, ArrayRef); 3] = [
		(SystemColumn::RowNumbers, Arc::new(UInt64Array::from_iter_values(1..=n as u64))),
		(SystemColumn::CreatedAt, Arc::new(datetime_array(vec![at_millis(0); n]))),
		(SystemColumn::UpdatedAt, Arc::new(datetime_array(vec![at_millis(0); n]))),
	];
	system.into_iter().fold(user, |columns, (column, array)| with_system_column(columns, column, array).unwrap())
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

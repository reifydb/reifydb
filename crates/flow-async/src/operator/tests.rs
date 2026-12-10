// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::Row;
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Diff, Diffs},
	},
};
use reifydb_testing_flow::rows::{layout_of, rows_of};
use reifydb_value::{
	factory::time::at_millis,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use super::*;

fn layout() -> RowLayout {
	layout_of(&[
		("v", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn columns(times: &[DateTime]) -> Vec<Row> {
	let layout = layout();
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
	rows_of(&layout, rows)
}

fn change(diffs: Diffs) -> Change {
	Change::from_flow(OperatorId(1), ChangeVersion::from(CommitVersion(1)), diffs, at_millis(0))
}

#[test]
fn the_substrate_stamps_output_with_the_max_input_time() {
	let mut diffs = Diffs::new();
	diffs.push(Diff::insert(columns(&[at_millis(1_000), at_millis(9_000), at_millis(5_000)])));

	let layout = layout();
	assert_eq!(latest_row_time(&[change(diffs)], &|_| Some(&layout)).unwrap(), Some(at_millis(9_000)));
}

#[test]
fn the_max_spans_every_diff_in_the_batch() {
	let mut diffs = Diffs::new();
	diffs.push(Diff::insert(columns(&[at_millis(1_000)])));
	diffs.push(Diff::insert(columns(&[at_millis(12_000)])));
	diffs.push(Diff::insert(columns(&[at_millis(3_000)])));

	let layout = layout();
	assert_eq!(latest_row_time(&[change(diffs)], &|_| Some(&layout)).unwrap(), Some(at_millis(12_000)));
}

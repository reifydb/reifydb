// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::Row;
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Diff, Diffs},
	},
};
use reifydb_testing::flow::rows::{layout_of, rows_of};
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

fn inserted(times: &[i64]) -> Diffs {
	let times: Vec<DateTime> = times.iter().map(|at| at_millis(*at)).collect();
	Diffs::from_iter([Diff::insert(columns(&times))])
}

fn per_member(members: Vec<Diffs>, changed_at: i64) -> OperatorOutput {
	OperatorOutput::targeted(TargetedDiffs::PerMember(members), at_millis(changed_at))
}

#[test]
fn appended_outputs_keep_their_order_and_the_latest_time() {
	let mut output = OperatorOutput::all(inserted(&[1]), at_millis(50));
	output.append(OperatorId(1), OperatorOutput::all(inserted(&[2]), at_millis(40))).unwrap();
	output.append(OperatorId(1), OperatorOutput::all(Diffs::new(), at_millis(60))).unwrap();

	let expected: Vec<Diff> = inserted(&[1]).into_iter().chain(inserted(&[2])).collect();
	assert!(matches!(&output.diffs, TargetedDiffs::All(diffs) if diffs.to_vec() == expected));
	assert_eq!(output.changed_at, at_millis(60));
}

#[test]
fn appended_member_outputs_stay_with_their_member() {
	// A later batch may reach a member the first one did not, its rows must not land on another view.
	let mut output = per_member(vec![inserted(&[1])], 1);
	output.append(OperatorId(1), per_member(vec![Diffs::new(), inserted(&[2])], 1)).unwrap();
	output.append(OperatorId(1), per_member(vec![inserted(&[3])], 1)).unwrap();

	let TargetedDiffs::PerMember(members) = output.diffs else {
		panic!("member outputs must stay member outputs");
	};
	let first: Vec<Diff> = inserted(&[1]).into_iter().chain(inserted(&[3])).collect();
	assert_eq!(
		members.iter().map(|diffs| diffs.to_vec()).collect::<Vec<_>>(),
		vec![first, inserted(&[2]).to_vec()]
	);
}

#[test]
fn a_silent_batch_never_decides_who_the_output_is_for() {
	// An operator without rows to emit answers for all, a member output after it must still be accepted.
	let mut output = OperatorOutput::all(Diffs::new(), at_millis(1));
	output.append(OperatorId(1), per_member(vec![inserted(&[1])], 1)).unwrap();
	output.append(OperatorId(1), OperatorOutput::all(Diffs::new(), at_millis(1))).unwrap();

	assert!(matches!(&output.diffs, TargetedDiffs::PerMember(members) if members.len() == 1));
}

#[test]
fn batches_that_emit_to_all_and_to_members_are_refused() {
	// Mixed targets must fail as they do inside one call, otherwise rows silently change their receiver.
	let mut output = OperatorOutput::all(inserted(&[1]), at_millis(1));
	let err = output.append(OperatorId(7), per_member(vec![inserted(&[2])], 1)).unwrap_err();
	assert!(err.to_string().contains("operator 7 emitted to all children and to single members"), "got: {err}");
}

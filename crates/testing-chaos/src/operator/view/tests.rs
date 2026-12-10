// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::catalog::flow::OperatorId,
};
use reifydb_testing_flow::rows::{layout_of, rows_of};
use reifydb_value::value::{
	datetime::DateTime,
	value_type::{ValueType, type_spec::TypeSpec},
};

use super::*;

fn layout() -> RowLayout {
	layout_of(&[
		("v", TypeSpec::bare(ValueType::Int64)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
	])
}

fn columns(numbers: &[u64]) -> Vec<Row> {
	let rows = numbers
		.iter()
		.map(|&number| {
			vec![
				("v", Value::Int64(number as i64)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(number)),
			]
		})
		.collect();
	rows_of(&layout(), rows)
}

fn change(diffs: Vec<Diff>) -> Change {
	Change::from_flow(OperatorId(1), ChangeVersion::from(CommitVersion(1)), diffs, DateTime::default())
}

#[test]
fn an_update_whose_post_lands_on_an_unrelated_live_row_is_incoherent() {
	let mut view = MaterializedView::empty();
	view.fold(&change(vec![Diff::insert(columns(&[1, 2]))]), Some(&layout()));
	assert!(view.incoherent.is_empty(), "precondition: two distinct rows fold cleanly");

	view.fold(&change(vec![Diff::update(columns(&[1]), columns(&[2]))]), Some(&layout()));

	assert_eq!(view.rows.len(), 1);
	assert_eq!(view.incoherent.len(), 1, "overwriting a live row must be reported, not absorbed");
}

#[test]
fn an_update_that_keeps_its_own_key_is_not_a_collision() {
	let mut view = MaterializedView::empty();
	view.fold(&change(vec![Diff::insert(columns(&[1, 2]))]), Some(&layout()));

	view.fold(&change(vec![Diff::update(columns(&[1]), columns(&[1]))]), Some(&layout()));

	assert_eq!(view.rows.len(), 2);
	assert!(view.incoherent.is_empty());
}

#[test]
fn a_batched_update_that_permutes_its_own_keys_is_not_a_collision() {
	let mut view = MaterializedView::empty();
	view.fold(&change(vec![Diff::insert(columns(&[1, 2]))]), Some(&layout()));

	view.fold(&change(vec![Diff::update(columns(&[1, 2]), columns(&[2, 1]))]), Some(&layout()));

	assert_eq!(view.rows.len(), 2);
	assert!(view.incoherent.is_empty(), "a permutation within one diff collides with nothing");
}

fn row(pairs: &[(&str, Value)]) -> MaterializedRow {
	MaterializedRow::from_pairs(pairs.iter().map(|(k, v)| (k.to_string(), v.clone())))
}

#[test]
fn projecting_resolves_indexes_through_the_recorded_column_order() {
	let mut view = MaterializedView::empty();
	view.columns = vec!["total".to_string(), "g".to_string()];
	view.insert(OutputKey::new(vec![Value::Int32(1)]), row(&[("g", Value::Int32(7)), ("total", Value::Int32(99))]));

	assert_eq!(
		view.projected(&[0, 1]),
		vec![vec![Value::Int32(99), Value::Int32(7)]],
		"index 0 must be `total` because that is what was emitted first, not `g` because it sorts first"
	);
	assert_eq!(view.projected(&[1]), vec![vec![Value::Int32(7)]], "a narrower projection must still resolve");
}

#[test]
fn projecting_keeps_duplicates_rather_than_collapsing_them() {
	let mut view = MaterializedView::empty();
	view.columns = vec!["g".to_string(), "total".to_string()];
	for number in 1..=2u64 {
		view.insert(
			OutputKey::new(vec![Value::Uint64(number)]),
			row(&[("g", Value::Int32(1)), ("total", Value::Int32(5))]),
		);
	}

	assert_eq!(
		view.projected(&[0, 1]).len(),
		2,
		"two distinct rows that project to the same tuple must both survive the projection"
	);
}

#[test]
fn rekeying_reports_two_rows_that_share_a_key_rather_than_collapsing_them() {
	let mut view = MaterializedView::empty();
	view.columns = vec!["lid".to_string(), "v".to_string()];
	for number in 1..=2u64 {
		view.insert(
			OutputKey::new(vec![Value::Uint64(number)]),
			row(&[("lid", Value::Int64(7)), ("v", Value::Int64(number as i64))]),
		);
	}

	let rekeyed = view.rekey(&RowKey::columns(["lid"]));

	assert_eq!(rekeyed.rows.len(), 1, "the collapse itself is unavoidable: one key holds one row");
	assert_eq!(
		rekeyed.incoherent.len(),
		1,
		"but it must be reported, or the collapse is indistinguishable from a single publish"
	);
}

#[test]
fn rekeying_carries_the_source_views_incoherence_forward() {
	let mut view = MaterializedView::empty();
	view.columns = vec!["lid".to_string()];
	view.incoherent.push("remove of absent row".to_string());
	view.insert(OutputKey::new(vec![Value::Uint64(1)]), row(&[("lid", Value::Int64(1))]));

	let rekeyed = view.rekey(&RowKey::columns(["lid"]));

	assert_eq!(
		rekeyed.incoherent,
		vec!["remove of absent row".to_string()],
		"the fold's report must survive the rekey"
	);
}

#[test]
fn rekeying_a_view_whose_keys_are_distinct_reports_nothing() {
	let mut view = MaterializedView::empty();
	view.columns = vec!["lid".to_string()];
	for number in 1..=2u64 {
		view.insert(OutputKey::new(vec![Value::Uint64(number)]), row(&[("lid", Value::Int64(number as i64))]));
	}

	let rekeyed = view.rekey(&RowKey::columns(["lid"]));

	assert_eq!(rekeyed.rows.len(), 2);
	assert!(rekeyed.incoherent.is_empty());
}

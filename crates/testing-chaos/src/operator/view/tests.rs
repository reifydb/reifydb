// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::UInt64Array;
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::catalog::flow::OperatorId,
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_value::value::{datetime::DateTime, system_columns::with_system_column, value_type::ValueType};

use super::*;

fn columns(numbers: &[u64]) -> RecordBatch {
	let mut buffer = ColumnBuilder::with_capacity(ValueType::Int64, numbers.len());
	for number in numbers {
		buffer.push_value(Value::Int64(*number as i64));
	}
	let values = batch(vec![buffer.finish("v")]).unwrap();
	with_system_column(values, SystemColumn::RowNumbers, Arc::new(UInt64Array::from(numbers.to_vec()))).unwrap()
}

fn change(diffs: Vec<Diff>) -> Change {
	Change::from_flow(OperatorId(1), ChangeVersion::from(CommitVersion(1)), diffs, DateTime::default())
}

#[test]
fn an_update_whose_post_lands_on_an_unrelated_live_row_is_incoherent() {
	let mut view = MaterializedView::empty();
	view.fold(&change(vec![Diff::insert(columns(&[1, 2]))]));
	assert!(view.incoherent.is_empty(), "precondition: two distinct rows fold cleanly");

	view.fold(&change(vec![Diff::update(columns(&[1]), columns(&[2]))]));

	assert_eq!(view.rows.len(), 1);
	assert_eq!(view.incoherent.len(), 1, "overwriting a live row must be reported, not absorbed");
}

#[test]
fn an_update_that_keeps_its_own_key_is_not_a_collision() {
	let mut view = MaterializedView::empty();
	view.fold(&change(vec![Diff::insert(columns(&[1, 2]))]));

	view.fold(&change(vec![Diff::update(columns(&[1]), columns(&[1]))]));

	assert_eq!(view.rows.len(), 2);
	assert!(view.incoherent.is_empty());
}

#[test]
fn a_batched_update_that_permutes_its_own_keys_is_not_a_collision() {
	let mut view = MaterializedView::empty();
	view.fold(&change(vec![Diff::insert(columns(&[1, 2]))]));

	view.fold(&change(vec![Diff::update(columns(&[1, 2]), columns(&[2, 1]))]));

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

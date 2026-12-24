// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{num::NonZeroUsize, ops::Range, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion, SourceVersion},
	interface::{
		catalog::{flow::OperatorId, id::object::ViewId, object::ObjectId},
		change::{Change, ChangeBatch, ChangeOrigin, Diff},
	},
};
use reifydb_testing::flow::rows::{layout_of, row_values, rows_of};
use reifydb_value::{
	factory::time::at_millis,
	value::{
		Value,
		diff_type::DiffType,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

fn layout() -> RowLayout {
	layout_of(&[("v", TypeSpec::bare(ValueType::Uint64))])
}

fn rows(values: Range<u64>) -> Vec<Row> {
	rows_of(&layout(), values.map(|v| vec![("v", Value::Uint64(v))]).collect())
}

fn from(mut diff: Diff, origin: u64) -> Diff {
	diff.set_origin(Some(ChangeOrigin::Flow(OperatorId(origin))));
	diff
}

fn change(diffs: Vec<Diff>) -> Change {
	let version = ChangeVersion {
		commit: CommitVersion(9),
		source: SourceVersion(7),
	};
	Change::from_object(ObjectId::View(ViewId(3)), version, diffs, at_millis(42))
}

fn batches(change: Change, rows_max: usize) -> Vec<Change> {
	let batches: Vec<ChangeBatch> = change.into_batches(NonZeroUsize::new(rows_max).unwrap()).collect();
	for (at, batch) in batches.iter().enumerate() {
		// An operator judges lateness once per change, so a wrong place would judge it again inside one.
		assert_eq!((batch.place.continues, batch.place.more), (at > 0, at + 1 < batches.len()), "batch {at}");
	}
	batches.into_iter().map(|batch| batch.change).collect()
}

fn values(rows: Option<&Arc<[Row]>>) -> Vec<u64> {
	let Some(rows) = rows else {
		return Vec::new();
	};
	row_values(&layout(), rows, "v")
		.into_iter()
		.map(|value| match value {
			Value::Uint64(v) => v,
			other => panic!("a test row holds a uint64, got {other:?}"),
		})
		.collect()
}

type Seen = (DiffType, Option<ChangeOrigin>, Vec<u64>, Vec<u64>);

fn seen(change: &Change) -> Vec<Seen> {
	change.diffs
		.iter()
		.map(|diff| (diff.kind(), diff.origin().cloned(), values(diff.pre()), values(diff.post())))
		.collect()
}

fn flow(origin: u64) -> Option<ChangeOrigin> {
	Some(ChangeOrigin::Flow(OperatorId(origin)))
}

#[test]
fn a_change_at_the_limit_is_one_batch_that_shares_its_rows() {
	// A copy here would make every ordinary change pay for the limit.
	let input = change(vec![Diff::insert(rows(0..2)), Diff::remove(rows(2..4))]);
	let first = input.diffs[0].post().unwrap().clone();

	let batches = batches(input.clone(), 4);

	assert_eq!(batches, vec![input]);
	assert!(Arc::ptr_eq(batches[0].diffs[0].post().unwrap(), &first));
}

#[test]
fn an_empty_change_is_still_one_batch() {
	// Without it an operator that must run on an empty change would never be called.
	assert_eq!(batches(change(vec![]), 1), vec![change(vec![])]);

	let no_rows = change(vec![Diff::insert(Vec::<Row>::new())]);
	assert_eq!(batches(no_rows.clone(), 1), vec![no_rows]);
}

#[test]
fn one_row_over_the_limit_makes_a_second_batch_of_one_row() {
	let batches = batches(change(vec![Diff::insert(rows(0..5))]), 4);

	assert_eq!(batches.iter().map(Change::row_count).collect::<Vec<_>>(), vec![4, 1]);
	assert_eq!(seen(&batches[0]), vec![(DiffType::Insert, None, vec![], vec![0, 1, 2, 3])]);
	assert_eq!(seen(&batches[1]), vec![(DiffType::Insert, None, vec![], vec![4])]);
}

#[test]
fn an_update_counts_once_and_keeps_each_pre_row_beside_its_post_row_across_a_boundary() {
	let batches = batches(change(vec![Diff::update(rows(0..5), rows(10..15))]), 3);

	assert_eq!(
		batches.iter().map(seen).collect::<Vec<_>>(),
		vec![
			vec![(DiffType::Update, None, vec![0, 1, 2], vec![10, 11, 12])],
			vec![(DiffType::Update, None, vec![3, 4], vec![13, 14])],
		]
	);
}

#[test]
fn several_diffs_share_a_batch_and_keep_their_order_kind_and_origin() {
	// The limit must hold over all diffs together, otherwise many small diffs pass it unseen.
	let batches = batches(
		change(vec![
			from(Diff::remove(rows(0..2)), 1),
			from(Diff::update(rows(2..6), rows(12..16)), 2),
			Diff::insert(rows(6..7)),
			from(Diff::insert(rows(7..12)), 3),
		]),
		4,
	);

	assert_eq!(
		batches.iter().map(seen).collect::<Vec<_>>(),
		vec![
			vec![
				(DiffType::Remove, flow(1), vec![0, 1], vec![]),
				(DiffType::Update, flow(2), vec![2, 3], vec![12, 13]),
			],
			vec![
				(DiffType::Update, flow(2), vec![4, 5], vec![14, 15]),
				(DiffType::Insert, None, vec![], vec![6]),
				(DiffType::Insert, flow(3), vec![], vec![7]),
			],
			vec![(DiffType::Insert, flow(3), vec![], vec![8, 9, 10, 11])],
		]
	);
}

#[test]
fn a_diff_that_ends_on_a_boundary_is_neither_cut_nor_followed_by_an_empty_batch() {
	let whole = Diff::insert(rows(0..3));
	let batches =
		batches(change(vec![whole.clone(), Diff::insert(rows(3..6)), Diff::insert(Vec::<Row>::new())]), 3);

	assert_eq!(batches.iter().map(Change::row_count).collect::<Vec<_>>(), vec![3, 3]);
	assert!(Arc::ptr_eq(batches[0].diffs[0].post().unwrap(), whole.post().unwrap()));
}

#[test]
fn every_batch_carries_the_origin_version_and_time_of_the_change() {
	let input = change(vec![Diff::insert(rows(0..7))]);
	let batches = batches(input.clone(), 2);

	assert_eq!(batches.len(), 4);
	for batch in &batches {
		assert_eq!(batch.origin, input.origin);
		assert_eq!(batch.version, input.version);
		assert_eq!(batch.changed_at, input.changed_at);
	}
}

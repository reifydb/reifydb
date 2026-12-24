// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_codec::row::layout::RowLayout;
use reifydb_testing::flow::rows::{layout_of, row_values, rows_of as build_rows};
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	system_columns::SystemColumn,
	value_type::{ValueType, type_spec::TypeSpec},
};

use super::*;
use crate::{
	common::{ChangeVersion, CommitVersion, SourceVersion},
	interface::{
		catalog::{flow::OperatorId, id::object::TableId, object::ObjectId},
		change::{Change, ChangeOrigin},
	},
};

fn narrow_layout() -> RowLayout {
	layout_of(&[
		("v", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
	])
}

fn row_number_layout() -> &'static RowLayout {
	static LAYOUT: LazyLock<RowLayout> = LazyLock::new(narrow_layout);
	&LAYOUT
}

fn cols(rows: &[(u64, i32)]) -> Vec<Row> {
	let layout = narrow_layout();
	let rows = rows
		.iter()
		.map(|&(rn, v)| vec![("v", Value::Int32(v)), (SystemColumn::RowNumbers.name(), Value::Uint64(rn))])
		.collect();
	build_rows(&layout, rows)
}

fn empty_batch() -> Vec<Row> {
	Vec::new()
}

fn insert(rows: &[(u64, i32)]) -> Diff {
	Diff::insert(cols(rows))
}

fn update(pre: &[(u64, i32)], post: &[(u64, i32)]) -> Diff {
	Diff::update(cols(pre), cols(post))
}

fn remove(rows: &[(u64, i32)]) -> Diff {
	Diff::remove(cols(rows))
}

fn rows_of(rows: &[Row]) -> Vec<(u64, i32)> {
	let layout = narrow_layout();
	let rns = row_values(&layout, rows, SystemColumn::RowNumbers.name()).into_iter().map(|value| match value {
		Value::Uint64(rn) => rn,
		other => panic!("expected Uint64, got {:?}", other),
	});
	let vals = row_values(&layout, rows, "v").into_iter().map(|value| match value {
		Value::Int32(v) => v,
		other => panic!("expected Int32, got {:?}", other),
	});
	rns.zip(vals).collect()
}

#[test]
fn insert_then_remove_annihilates() {
	let out = consolidate_diffs(vec![insert(&[(1, 10)]), remove(&[(1, 10)])], &|_| Some(row_number_layout()))
		.unwrap();
	assert!(out.is_empty(), "insert+remove of the same row must annihilate, got {:?}", out.len());
}

#[test]
fn remove_then_insert_stays_two_rows() {
	let out = consolidate_diffs(vec![remove(&[(1, 10)]), insert(&[(1, 20)])], &|_| Some(row_number_layout()))
		.unwrap();
	assert_eq!(out.len(), 2, "a remove then an insert of one row number must stay two diffs");
	assert_eq!(out[0].kind(), DiffType::Remove);
	assert_eq!(rows_of(out[0].pre().unwrap()), vec![(1, 10)]);
	assert_eq!(out[1].kind(), DiffType::Insert);
	assert_eq!(rows_of(out[1].post().unwrap()), vec![(1, 20)]);
}

#[test]
fn insert_then_update_collapses_to_insert() {
	let out = consolidate_diffs(vec![insert(&[(1, 10)]), update(&[(1, 10)], &[(1, 20)])], &|_| {
		Some(row_number_layout())
	})
	.unwrap();
	assert_eq!(out.len(), 1);
	match &out[0] {
		Diff::Insert {
			post,
			..
		} => assert_eq!(rows_of(post), vec![(1, 20)]),
		other => panic!("expected insert, got {:?}", other.kind()),
	}
}

#[test]
fn update_then_update_keeps_first_pre_and_last_post() {
	let out = consolidate_diffs(vec![update(&[(1, 10)], &[(1, 20)]), update(&[(1, 20)], &[(1, 30)])], &|_| {
		Some(row_number_layout())
	})
	.unwrap();
	assert_eq!(out.len(), 1);
	match &out[0] {
		Diff::Update {
			pre,
			post,
			..
		} => {
			assert_eq!(rows_of(pre), vec![(1, 10)]);
			assert_eq!(rows_of(post), vec![(1, 30)]);
		}
		other => panic!("expected update, got {:?}", other.kind()),
	}
}

#[test]
fn update_then_remove_keeps_first_pre() {
	let out = consolidate_diffs(vec![update(&[(1, 10)], &[(1, 20)]), remove(&[(1, 20)])], &|_| {
		Some(row_number_layout())
	})
	.unwrap();
	assert_eq!(out.len(), 1);
	match &out[0] {
		Diff::Remove {
			pre,
			..
		} => assert_eq!(rows_of(pre), vec![(1, 10)]),
		other => panic!("expected remove, got {:?}", other.kind()),
	}
}

#[test]
fn later_insert_supersedes_earlier() {
	let out = consolidate_diffs(vec![insert(&[(1, 10)]), insert(&[(1, 20)])], &|_| Some(row_number_layout()))
		.unwrap();
	assert_eq!(out.len(), 1);
	match &out[0] {
		Diff::Insert {
			post,
			..
		} => assert_eq!(rows_of(post), vec![(1, 20)]),
		other => panic!("expected insert, got {:?}", other.kind()),
	}
}

#[test]
fn same_row_number_different_origin_does_not_interact() {
	let origin_a = Some(ChangeOrigin::Object(ObjectId::Table(TableId::persistent(1))));
	let origin_b = Some(ChangeOrigin::Object(ObjectId::Table(TableId::persistent(2))));
	let mut removed = remove(&[(1, 10)]);
	removed.set_origin(origin_a.clone());
	let mut inserted = insert(&[(1, 20)]);
	inserted.set_origin(origin_b.clone());

	let out = consolidate_diffs(vec![removed, inserted], &|_| Some(row_number_layout())).unwrap();

	assert_eq!(out.len(), 2, "cross-origin diffs must not fuse into an update");
	assert_eq!(out[0].kind(), DiffType::Remove);
	assert_eq!(out[0].origin(), origin_a.as_ref());
	assert_eq!(out[1].kind(), DiffType::Insert);
	assert_eq!(out[1].origin(), origin_b.as_ref());
}

#[test]
fn multi_row_batch_splits_and_keeps_survivor_order() {
	let out = consolidate_diffs(vec![insert(&[(3, 30), (1, 10), (2, 20)]), remove(&[(1, 10)])], &|_| {
		Some(row_number_layout())
	})
	.unwrap();
	assert_eq!(out.len(), 1);
	match &out[0] {
		Diff::Insert {
			post,
			..
		} => assert_eq!(rows_of(post), vec![(3, 30), (2, 20)]),
		other => panic!("expected insert, got {:?}", other.kind()),
	}
}

#[test]
fn update_batch_split_keeps_pre_post_alignment() {
	let out =
		consolidate_diffs(vec![update(&[(1, 10), (2, 20)], &[(1, 11), (2, 21)]), remove(&[(1, 11)])], &|_| {
			Some(row_number_layout())
		})
		.unwrap();
	assert_eq!(out.len(), 2);
	match &out[0] {
		Diff::Remove {
			pre,
			..
		} => assert_eq!(rows_of(pre), vec![(1, 10)]),
		other => panic!("expected remove, got {:?}", other.kind()),
	}
	match &out[1] {
		Diff::Update {
			pre,
			post,
			..
		} => {
			assert_eq!(rows_of(pre), vec![(2, 20)]);
			assert_eq!(rows_of(post), vec![(2, 21)]);
		}
		other => panic!("expected update, got {:?}", other.kind()),
	}
}

#[test]
fn zero_row_diff_does_not_block_consolidation() {
	let out = consolidate_diffs(vec![insert(&[(1, 10)]), Diff::insert(empty_batch()), remove(&[(1, 10)])], &|_| {
		Some(row_number_layout())
	})
	.unwrap();
	assert!(out.is_empty(), "an empty diff must not disable row consolidation");
}

#[test]
fn coalesce_drops_zero_row_diffs_on_the_fast_path() {
	let out = coalesce_diffs(
		vec![insert(&[(1, 10)]), Diff::update(empty_batch(), empty_batch()), remove(&[(2, 20)])],
		&|_| Some(row_number_layout()),
	)
	.unwrap();
	assert_eq!(out.len(), 2);
	assert_eq!(out[0].kind(), DiffType::Insert);
	assert_eq!(out[1].kind(), DiffType::Remove);
}

#[test]
fn fast_path_without_overlap_preserves_diff_order_and_shape() {
	let out = coalesce_diffs(vec![remove(&[(2, 20)]), insert(&[(1, 10)])], &|_| Some(row_number_layout())).unwrap();
	assert_eq!(out.len(), 2);
	assert_eq!(out[0].kind(), DiffType::Remove);
	assert_eq!(out[1].kind(), DiffType::Insert);
	assert_eq!(rows_of(out[0].pre().unwrap()), vec![(2, 20)]);
	assert_eq!(rows_of(out[1].post().unwrap()), vec![(1, 10)]);
}

#[test]
fn insert_only_batches_take_the_fast_path_untouched() {
	let out = coalesce_diffs(vec![insert(&[(1, 10)]), insert(&[(1, 20)])], &|_| Some(row_number_layout())).unwrap();
	assert_eq!(out.len(), 1);
	match &out[0] {
		Diff::Insert {
			post,
			..
		} => assert_eq!(rows_of(post), vec![(1, 10), (1, 20)]),
		other => panic!("expected insert, got {:?}", other.kind()),
	}
}

#[test]
fn cross_kind_overlap_triggers_consolidation() {
	let out = coalesce_diffs(vec![insert(&[(1, 10), (2, 20)]), remove(&[(1, 10)])], &|_| Some(row_number_layout()))
		.unwrap();
	assert_eq!(out.len(), 1);
	match &out[0] {
		Diff::Insert {
			post,
			..
		} => assert_eq!(rows_of(post), vec![(2, 20)]),
		other => panic!("expected insert, got {:?}", other.kind()),
	}
}

#[test]
fn insert_update_overlap_triggers_consolidation() {
	let out =
		coalesce_diffs(
			vec![insert(&[(1, 10)]), update(&[(1, 10)], &[(1, 20)])],
			&|_| Some(row_number_layout()),
		)
		.unwrap();
	assert_eq!(out.len(), 1);
	match &out[0] {
		Diff::Insert {
			post,
			..
		} => assert_eq!(rows_of(post), vec![(1, 20)]),
		other => panic!("expected insert, got {:?}", other.kind()),
	}
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "diff consolidation keys an update row by its post row number")]
fn a_mismatched_update_beside_a_disjoint_kind_still_trips_the_row_number_check() {
	let _ = coalesce_diffs(vec![insert(&[(10, 100)]), update(&[(1, 10)], &[(2, 20)])], &|_| {
		Some(row_number_layout())
	});
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "diff consolidation keys an update row by its post row number")]
fn a_mismatched_update_in_canonical_input_still_trips_the_row_number_check() {
	let _ = consolidate_diffs(vec![update(&[(1, 10)], &[(2, 20)])], &|_| Some(row_number_layout()));
}

fn wide(rows: &[(u64, i32)]) -> Vec<Row> {
	let layout = layout_of(&[
		("v", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		("w", TypeSpec::bare(ValueType::Int32)),
	]);
	let rows = rows
		.iter()
		.map(|&(rn, v)| {
			vec![
				("v", Value::Int32(v)),
				("w", Value::Int32(v)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(rn)),
			]
		})
		.collect();
	build_rows(&layout, rows)
}

#[test]
fn update_update_overlap_folds() {
	let out = coalesce_diffs(vec![update(&[(1, 10)], &[(1, 20)]), update(&[(1, 20)], &[(1, 30)])], &|_| {
		Some(row_number_layout())
	})
	.unwrap();
	assert_eq!(out.len(), 1, "same-row updates must fold, got {} diffs", out.len());
	match &out[0] {
		Diff::Update {
			pre,
			post,
			..
		} => {
			assert_eq!(rows_of(pre), vec![(1, 10)]);
			assert_eq!(rows_of(post), vec![(1, 30)]);
		}
		other => panic!("expected update, got {:?}", other.kind()),
	}
}

#[test]
fn update_update_overlap_across_column_sets_folds() {
	let out = coalesce_diffs(
		vec![update(&[(1, 10)], &[(1, 20)]), Diff::update(wide(&[(1, 20)]), wide(&[(1, 30)]))],
		&|_| Some(row_number_layout()),
	)
	.unwrap();
	assert_eq!(out.len(), 1, "same-row updates must fold across column sets, got {} diffs", out.len());
	match &out[0] {
		Diff::Update {
			pre,
			post,
			..
		} => {
			assert_eq!(rows_of(pre), vec![(1, 10)]);
			assert_eq!(rows_of(post), vec![(1, 30)]);
		}
		other => panic!("expected update, got {:?}", other.kind()),
	}
}

#[test]
fn disjoint_updates_keep_the_fast_path() {
	let out = coalesce_diffs(
		vec![
			update(&[(1, 10)], &[(1, 11)]),
			Diff::update(wide(&[(2, 20)]), wide(&[(2, 21)])),
			update(&[(3, 30)], &[(3, 31)]),
		],
		&|_| Some(row_number_layout()),
	)
	.unwrap();
	assert_eq!(out.len(), 3, "disjoint updates must keep their order and boundaries, got {} diffs", out.len());
	let firsts: Vec<(u64, i32)> = out.iter().flat_map(|diff| rows_of(diff.post().unwrap())).collect();
	assert_eq!(firsts, vec![(1, 11), (2, 21), (3, 31)]);
}

#[test]
fn remove_remove_overlap_stays_unfolded() {
	let out = coalesce_diffs(vec![remove(&[(1, 10)]), remove(&[(1, 10)])], &|_| Some(row_number_layout())).unwrap();
	assert_eq!(out.len(), 1);
	match &out[0] {
		Diff::Remove {
			pre,
			..
		} => assert_eq!(rows_of(pre), vec![(1, 10), (1, 10)]),
		other => panic!("expected remove, got {:?}", other.kind()),
	}
}

#[test]
fn merge_folds_a_join_shaped_inbox_to_one_update_per_row() {
	let rows: [u64; 6] = [67, 126, 124, 41, 123, 125];
	let value = |row: u64, step: i32| (row, row as i32 * 10 + step);
	let mut diffs: Vec<Diff> = rows.iter().map(|&row| update(&[value(row, 0)], &[value(row, 1)])).collect();
	diffs.extend(rows.iter().map(|&row| Diff::update(wide(&[value(row, 1)]), wide(&[value(row, 2)]))));
	let inbox =
		Change::from_flow(OperatorId(389), ChangeVersion::from(CommitVersion(1)), diffs, DateTime::default());

	let merged = Change::merge(vec![inbox], &|_| Some(row_number_layout())).unwrap();

	assert_eq!(merged.row_count(), rows.len(), "every joined row must reach the operator once");
	let mut seen: Vec<(u64, i32, i32)> = Vec::new();
	for diff in &merged.diffs {
		let Diff::Update {
			pre,
			post,
			..
		} = diff
		else {
			panic!("expected only updates, got {:?}", diff.kind());
		};
		for ((row, before), (_, after)) in rows_of(pre).into_iter().zip(rows_of(post)) {
			seen.push((row, before, after));
		}
	}
	seen.sort();
	let mut expected: Vec<(u64, i32, i32)> =
		rows.iter().map(|&row| (row, value(row, 0).1, value(row, 2).1)).collect();
	expected.sort();
	assert_eq!(seen, expected, "each row keeps its first pre and its last post");
}

fn table_change(table: u64, at: u64, diffs: Vec<Diff>) -> Change {
	Change::from_object(
		ObjectId::Table(TableId::persistent(table)),
		ChangeVersion {
			commit: CommitVersion(at + 10),
			source: SourceVersion(at),
		},
		diffs,
		DateTime::from_nanos(at as i64),
	)
}

#[test]
fn merge_folds_a_chain_of_updates_across_sources_to_first_pre_and_last_post() {
	let merged = Change::merge(
		vec![
			table_change(1, 1, vec![update(&[(1, 10)], &[(1, 11)])]),
			table_change(1, 5, vec![update(&[(1, 11)], &[(1, 12)]), update(&[(2, 20)], &[(2, 21)])]),
			table_change(1, 9, vec![update(&[(1, 12)], &[(1, 13)])]),
		],
		&|_| Some(row_number_layout()),
	)
	.unwrap();

	assert_eq!(merged.version.commit, CommitVersion(19), "the merged change must carry the newest commit");
	assert_eq!(merged.version.source, SourceVersion(9), "the merged change must carry the newest source");
	assert_eq!(merged.changed_at, DateTime::from_nanos(9));
	let mut seen: Vec<((u64, i32), (u64, i32))> = Vec::new();
	for diff in &merged.diffs {
		let Diff::Update {
			pre,
			post,
			..
		} = diff
		else {
			panic!("expected only updates, got {:?}", diff.kind());
		};
		seen.extend(rows_of(pre).into_iter().zip(rows_of(post)));
	}
	seen.sort();
	assert_eq!(seen, vec![((1, 10), (1, 13)), ((2, 20), (2, 21))], "each row keeps its first pre and last post");
}

#[test]
fn merge_drops_a_row_inserted_and_removed_inside_the_fold() {
	let merged = Change::merge(
		vec![
			table_change(1, 1, vec![insert(&[(3, 30)]), insert(&[(4, 40)])]),
			table_change(1, 5, vec![remove(&[(3, 30)])]),
		],
		&|_| Some(row_number_layout()),
	)
	.unwrap();

	let rows: Vec<(DiffType, Vec<(u64, i32)>)> =
		merged.diffs.iter().map(|diff| (diff.kind(), rows_of(diff.post().or(diff.pre()).unwrap()))).collect();
	assert_eq!(rows, vec![(DiffType::Insert, vec![(4, 40)])]);
}

#[test]
fn merge_keeps_a_remove_before_an_insert_of_one_row_number_across_sources() {
	let merged = Change::merge(
		vec![table_change(1, 1, vec![remove(&[(1, 10)])]), table_change(1, 5, vec![insert(&[(1, 20)])])],
		&|_| Some(row_number_layout()),
	)
	.unwrap();

	assert_eq!(merged.version.source, SourceVersion(5));
	let kinds: Vec<DiffType> = merged.diffs.iter().map(Diff::kind).collect();
	assert_eq!(kinds, vec![DiffType::Remove, DiffType::Insert], "a remove then an insert must stay in order");
	assert_eq!(rows_of(merged.diffs[0].pre().unwrap()), vec![(1, 10)]);
	assert_eq!(rows_of(merged.diffs[1].post().unwrap()), vec![(1, 20)]);
}

#[test]
fn merge_keeps_one_row_number_from_two_origins_apart() {
	let merged = Change::merge(
		vec![
			table_change(1, 1, vec![update(&[(1, 10)], &[(1, 11)])]),
			table_change(2, 5, vec![update(&[(1, 20)], &[(1, 21)])]),
		],
		&|_| Some(row_number_layout()),
	)
	.unwrap();

	let mut posts: Vec<(u64, i32)> = merged.diffs.iter().flat_map(|diff| rows_of(diff.post().unwrap())).collect();
	posts.sort();
	assert_eq!(posts, vec![(1, 11), (1, 21)], "both origins' row 1 must survive with their own value");
}

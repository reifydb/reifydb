// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	column_block::ColumnStats,
	id::{buffer::SeriesId, column::ColumnBlockId, object::NamespaceId},
};

use super::*;

fn bucket(start: u64, width: u64, stats: Vec<ColumnStats>) -> ColumnBlock {
	ColumnBlock {
		id: ColumnBlockId(start),
		namespace: NamespaceId(1),
		source: ColumnBlockSource::Series {
			series_id: SeriesId(1),
			partition: None,
			start,
			end: start + width,
		},
		row_count: 10,
		partition_values: Vec::new(),
		stats,
	}
}

fn stat(column: &str, min: Option<i32>, max: Option<i32>) -> ColumnStats {
	ColumnStats {
		column: column.into(),
		min: min.map(Value::Int32),
		max: max.map(Value::Int32),
		none_count: 0,
	}
}

fn starts(blocks: &[ColumnBlock]) -> Vec<u64> {
	blocks.iter()
		.map(|block| match block.source {
			ColumnBlockSource::Series {
				start,
				..
			} => start,
			_ => panic!("fixture builds series buckets only"),
		})
		.collect()
}

fn three_buckets() -> Vec<ColumnBlock> {
	vec![bucket(0, 100, vec![]), bucket(100, 100, vec![]), bucket(200, 100, vec![])]
}

#[test]
fn no_filters_keeps_everything() {
	let kept = prune_series_blocks(three_buckets(), None, None, None);
	assert_eq!(starts(&kept), vec![0, 100, 200]);
}

#[test]
fn a_range_below_every_bucket_keeps_nothing() {
	let kept = prune_series_blocks(three_buckets(), None, Some(0), None);
	assert!(kept.is_empty());
}

#[test]
fn a_range_inside_one_bucket_keeps_one() {
	let kept = prune_series_blocks(three_buckets(), Some(120), Some(130), None);
	assert_eq!(starts(&kept), vec![100]);
}

#[test]
fn a_range_that_straddles_a_boundary_keeps_both() {
	let kept = prune_series_blocks(three_buckets(), Some(99), Some(101), None);
	assert_eq!(starts(&kept), vec![0, 100]);
}

#[test]
fn a_bucket_that_ends_exactly_at_the_range_start_is_dropped() {
	let kept = prune_series_blocks(three_buckets(), Some(100), None, None);
	assert_eq!(starts(&kept), vec![100, 200]);
}

#[test]
fn a_bucket_that_starts_exactly_at_the_range_end_is_dropped() {
	let kept = prune_series_blocks(three_buckets(), None, Some(100), None);
	assert_eq!(starts(&kept), vec![0]);
}

#[test]
fn a_missing_stats_entry_keeps_the_block() {
	let blocks = vec![bucket(0, 100, vec![stat("other", Some(0), Some(1))])];
	let predicate = Predicate::Eq(ColRef::from("value"), Value::Int32(500));
	let kept = prune_series_blocks(blocks, None, None, Some(&predicate));
	assert_eq!(starts(&kept), vec![0]);
}

#[test]
fn a_none_min_keeps_the_block() {
	let blocks = vec![bucket(0, 100, vec![stat("value", None, Some(10))])];
	let predicate = Predicate::Eq(ColRef::from("value"), Value::Int32(500));
	let kept = prune_series_blocks(blocks, None, None, Some(&predicate));
	assert_eq!(starts(&kept), vec![0]);
}

#[test]
fn stats_that_exclude_the_value_drop_the_block() {
	let blocks = vec![
		bucket(0, 100, vec![stat("value", Some(0), Some(9))]),
		bucket(100, 100, vec![stat("value", Some(10), Some(19))]),
	];
	let predicate = Predicate::Eq(ColRef::from("value"), Value::Int32(15));
	let kept = prune_series_blocks(blocks, None, None, Some(&predicate));
	assert_eq!(starts(&kept), vec![100]);
}

#[test]
fn a_value_on_the_bound_keeps_the_block() {
	let blocks = [bucket(0, 100, vec![stat("value", Some(10), Some(20))])];
	for probe in [10, 20] {
		let predicate = Predicate::Eq(ColRef::from("value"), Value::Int32(probe));
		let kept = prune_series_blocks(vec![blocks[0].clone()], None, None, Some(&predicate));
		assert_eq!(starts(&kept), vec![0], "value {probe} sits on a bound and must be kept");
	}
}

#[test]
fn a_type_mismatch_between_bound_and_probe_keeps_the_block() {
	let blocks = vec![bucket(0, 100, vec![stat("value", Some(0), Some(9))])];
	let predicate = Predicate::Eq(ColRef::from("value"), Value::Utf8("x".into()));
	let kept = prune_series_blocks(blocks, None, None, Some(&predicate));
	assert_eq!(starts(&kept), vec![0]);
}

#[test]
fn a_non_orderable_bound_keeps_the_block() {
	let stats = vec![ColumnStats {
		column: "value".into(),
		min: Some(Value::List(vec![])),
		max: Some(Value::List(vec![])),
		none_count: 0,
	}];
	let blocks = vec![bucket(0, 100, stats)];
	let predicate = Predicate::Eq(ColRef::from("value"), Value::List(vec![]));
	let kept = prune_series_blocks(blocks, None, None, Some(&predicate));
	assert_eq!(starts(&kept), vec![0]);
}

#[test]
fn each_comparison_drops_only_the_blocks_it_excludes() {
	let low = bucket(0, 100, vec![stat("value", Some(0), Some(10))]);
	let high = bucket(100, 100, vec![stat("value", Some(20), Some(30))]);
	let cases = [
		(Predicate::Lt(ColRef::from("value"), Value::Int32(15)), vec![0u64]),
		(Predicate::LtEq(ColRef::from("value"), Value::Int32(0)), vec![0]),
		(Predicate::Gt(ColRef::from("value"), Value::Int32(15)), vec![100]),
		(Predicate::GtEq(ColRef::from("value"), Value::Int32(30)), vec![100]),
		(Predicate::Lt(ColRef::from("value"), Value::Int32(0)), vec![]),
		(Predicate::Gt(ColRef::from("value"), Value::Int32(30)), vec![]),
	];
	for (predicate, expected) in cases {
		let kept = prune_series_blocks(vec![low.clone(), high.clone()], None, None, Some(&predicate));
		assert_eq!(starts(&kept), expected, "{predicate:?}");
	}
}

#[test]
fn and_drops_a_block_that_any_clause_excludes() {
	let blocks = vec![bucket(0, 100, vec![stat("value", Some(0), Some(9))])];
	let predicate = Predicate::And(vec![
		Predicate::GtEq(ColRef::from("value"), Value::Int32(5)),
		Predicate::GtEq(ColRef::from("value"), Value::Int32(50)),
	]);
	let kept = prune_series_blocks(blocks, None, None, Some(&predicate));
	assert!(kept.is_empty());
}

#[test]
fn or_keeps_a_block_that_any_clause_admits() {
	let blocks = vec![bucket(0, 100, vec![stat("value", Some(0), Some(9))])];
	let predicate = Predicate::Or(vec![
		Predicate::GtEq(ColRef::from("value"), Value::Int32(50)),
		Predicate::Lt(ColRef::from("value"), Value::Int32(5)),
	]);
	let kept = prune_series_blocks(blocks, None, None, Some(&predicate));
	assert_eq!(starts(&kept), vec![0]);
	let impossible = Predicate::Or(vec![
		Predicate::GtEq(ColRef::from("value"), Value::Int32(50)),
		Predicate::Gt(ColRef::from("value"), Value::Int32(90)),
	]);
	let kept = prune_series_blocks(
		vec![bucket(0, 100, vec![stat("value", Some(0), Some(9))])],
		None,
		None,
		Some(&impossible),
	);
	assert!(kept.is_empty());
}

#[test]
fn a_predicate_the_statistics_cannot_answer_keeps_the_block() {
	let blocks = [bucket(0, 100, vec![stat("value", Some(0), Some(9))])];
	let cases = [
		Predicate::Ne(ColRef::from("value"), Value::Int32(5)),
		Predicate::Not(Box::new(Predicate::Eq(ColRef::from("value"), Value::Int32(5)))),
		Predicate::In(ColRef::from("value"), vec![Value::Int32(500)]),
		Predicate::IsNone(ColRef::from("value")),
		Predicate::IsNotNone(ColRef::from("value")),
	];
	for predicate in cases {
		let kept = prune_series_blocks(vec![blocks[0].clone()], None, None, Some(&predicate));
		assert_eq!(starts(&kept), vec![0], "{predicate:?}");
	}
}

#[test]
fn the_key_range_and_the_statistics_both_apply() {
	let blocks = vec![
		bucket(0, 100, vec![stat("value", Some(0), Some(9))]),
		bucket(100, 100, vec![stat("value", Some(0), Some(9))]),
		bucket(200, 100, vec![stat("value", Some(50), Some(59))]),
	];
	let predicate = Predicate::GtEq(ColRef::from("value"), Value::Int32(50));
	let kept = prune_series_blocks(blocks, Some(100), None, Some(&predicate));
	assert_eq!(starts(&kept), vec![200]);
}

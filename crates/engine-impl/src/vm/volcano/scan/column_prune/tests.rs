// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{
		column_block::ColumnStats,
		id::{buffer::SeriesId, column::ColumnBlockId, object::NamespaceId},
	},
	value::stats::{BoundOp, ValueRange},
};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_expression::reference::VariableExpression;
use reifydb_value::{
	fragment::Fragment,
	value::{Value, datetime::DateTime, value_type::ValueType},
};

use super::*;

fn bucket(start: u64, width: u64) -> ColumnBlock {
	ColumnBlock {
		id: ColumnBlockId(start),
		namespace: NamespaceId(1),
		source: ColumnBlockSource::Series {
			series_id: SeriesId::persistent(1),
			partition: None,
			start,
			end: start + width,
		},
		row_count: 10,
		partition_values: Vec::new(),
		newest_time: DateTime::default(),
		stats: Vec::new(),
	}
}

fn starts(blocks: &[ColumnBlock]) -> Vec<u64> {
	blocks.iter()
		.map(|block| match block.source {
			ColumnBlockSource::Series {
				start,
				..
			} => start,
		})
		.collect()
}

fn three_buckets() -> Vec<ColumnBlock> {
	vec![bucket(0, 100), bucket(100, 100), bucket(200, 100)]
}

#[test]
fn no_filters_keeps_everything() {
	let kept = prune_series_blocks(three_buckets(), None, None);
	assert_eq!(starts(&kept), vec![0, 100, 200]);
}

#[test]
fn a_range_below_every_bucket_keeps_nothing() {
	let kept = prune_series_blocks(three_buckets(), None, Some(0));
	assert!(kept.is_empty());
}

#[test]
fn a_range_inside_one_bucket_keeps_one() {
	let kept = prune_series_blocks(three_buckets(), Some(120), Some(130));
	assert_eq!(starts(&kept), vec![100]);
}

#[test]
fn a_range_that_straddles_a_boundary_keeps_both() {
	let kept = prune_series_blocks(three_buckets(), Some(99), Some(101));
	assert_eq!(starts(&kept), vec![0, 100]);
}

#[test]
fn a_bucket_that_ends_exactly_at_the_range_start_is_dropped() {
	let kept = prune_series_blocks(three_buckets(), Some(100), None);
	assert_eq!(starts(&kept), vec![100, 200]);
}

#[test]
fn a_bucket_that_starts_exactly_at_the_range_end_is_dropped() {
	let kept = prune_series_blocks(three_buckets(), None, Some(100));
	assert_eq!(starts(&kept), vec![0]);
}

fn with_stats(start: u64, min: i64, max: i64) -> ColumnBlock {
	ColumnBlock {
		stats: vec![ColumnStats {
			column: "v".to_string(),
			range: ValueRange {
				min: Value::Int64(min),
				max: Value::Int64(max),
			},
		}],
		..bucket(start, 100)
	}
}

fn above(value: i64) -> ColumnBound {
	ColumnBound {
		column: "v".to_string(),
		op: BoundOp::GreaterThan,
		value: Value::Int64(value),
	}
}

#[test]
fn a_bound_drops_only_the_blocks_whose_stats_exclude_it() {
	// A block without stats for the column may still match, so only a proven miss is dropped.
	let blocks = vec![with_stats(0, 1, 10), with_stats(100, 11, 20), bucket(200, 100)];
	let kept = prune_by_bounds(blocks, &[above(10)]);
	assert_eq!(starts(&kept), vec![100, 200]);
}

#[test]
fn no_bounds_keep_every_block() {
	// A scan without a filter must open exactly the blocks it opened before stats existed.
	let blocks = vec![with_stats(0, 1, 10), with_stats(100, 11, 20)];
	assert_eq!(starts(&prune_by_bounds(blocks, &[])), vec![0, 100]);
}

#[test]
fn row_ranges_intersect_across_columns_with_different_chunk_edges() {
	// Chunk edges differ per column, so pruning must meet on rows, never on chunk indexes.
	let left = vec![0..4, 8..12];
	let right = vec![3..6, 9..10, 11..15];
	assert_eq!(intersect_rows(&left, &right), vec![3..4, 9..10, 11..12]);
	assert_eq!(intersect_rows(&[0..10], &[0..3, 3..10]), vec![0..10]);
	assert!(intersect_rows(&[0..4], &[]).is_empty());
}

#[test]
fn a_parameter_bound_resolves_in_the_column_type_or_is_dropped() {
	// A parameter that does not fit the column exactly must not prune, otherwise matching rows vanish.
	let node = |name: &str| ColumnBoundNode {
		column: "v".to_string(),
		ty: ValueType::Int64,
		op: BoundOp::GreaterThan,
		value: ColumnBoundValue::Variable(VariableExpression {
			fragment: Fragment::internal(name),
		}),
	};
	let mut symbols = SymbolTable::new();
	symbols.set("1".to_string(), Variable::scalar(Value::Int8(5)), false).unwrap();
	symbols.set("2".to_string(), Variable::scalar(Value::Utf8("5".into())), false).unwrap();
	let resolved = resolve_column_bounds(&[node("$1"), node("$2"), node("$3")], &symbols);
	assert_eq!(resolved, vec![above(5)]);
}

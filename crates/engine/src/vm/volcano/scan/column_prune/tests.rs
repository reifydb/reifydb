// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	id::{buffer::SeriesId, column::ColumnBlockId, object::NamespaceId},
};

use reifydb_value::value::datetime::DateTime;

use super::*;

fn bucket(start: u64, width: u64) -> ColumnBlock {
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
		newest_updated_at: DateTime::default(),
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

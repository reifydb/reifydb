// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::id::object::NamespaceId, partition::partition_of_exact_values};
use reifydb_value::value::{Value, datetime::DateTime};

use super::*;

fn series_block(id: u64, series_id: u64, bucket_start: u64) -> ColumnBlock {
	ColumnBlock {
		id: ColumnBlockId(id),
		namespace: NamespaceId(1),
		source: ColumnBlockSource::Series {
			series_id: SeriesId::persistent(series_id),
			partition: None,
			start: bucket_start,
			end: bucket_start + 100,
		},
		row_count: 0,
		partition_values: Vec::new(),
		newest_time: DateTime::default(),
		stats: Vec::new(),
	}
}

fn partitioned_series_block(id: u64, series_id: u64, bucket_start: u64, partition: Partition) -> ColumnBlock {
	ColumnBlock {
		id: ColumnBlockId(id),
		namespace: NamespaceId(1),
		source: ColumnBlockSource::Series {
			series_id: SeriesId::persistent(series_id),
			partition: Some(partition),
			start: bucket_start,
			end: bucket_start + 100,
		},
		row_count: 0,
		partition_values: Vec::new(),
		newest_time: DateTime::default(),
		stats: Vec::new(),
	}
}

#[test]
fn series_blocks_listed_in_bucket_order() {
	let cat = CatalogCache::new();
	cat.set_column_block(ColumnBlockId(1), CommitVersion(1), Some(series_block(1, 7, 200)));
	cat.set_column_block(ColumnBlockId(2), CommitVersion(1), Some(series_block(2, 7, 0)));
	cat.set_column_block(ColumnBlockId(3), CommitVersion(1), Some(series_block(3, 7, 100)));

	let all = cat.list_column_blocks_for_series_at(SeriesId::persistent(7), CommitVersion(1)).unwrap();
	let starts: Vec<u64> = all
		.iter()
		.map(|s| match s.source {
			ColumnBlockSource::Series {
				start,
				..
			} => start,
		})
		.collect();
	assert_eq!(starts, vec![0, 100, 200]);
}

#[test]
fn unpartitioned_listing_does_not_see_a_partitioned_block() {
	let cat = CatalogCache::new();
	let us = partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap();
	cat.set_column_block(ColumnBlockId(1), CommitVersion(1), Some(partitioned_series_block(1, 7, 100, us)));

	assert!(cat
		.list_column_blocks_for_series_partition_at(
			SeriesId::persistent(7),
			Partition::default(),
			CommitVersion(1)
		)
		.unwrap()
		.is_empty());
}

#[test]
fn partition_scoped_listing_reads_only_its_own_partition() {
	let cat = CatalogCache::new();
	let us = partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap();
	let eu = partition_of_exact_values(&[Value::Utf8("eu".to_string())]).unwrap();
	cat.set_column_block(ColumnBlockId(1), CommitVersion(1), Some(partitioned_series_block(1, 7, 0, us.clone())));
	cat.set_column_block(ColumnBlockId(2), CommitVersion(1), Some(partitioned_series_block(2, 7, 100, us.clone())));
	cat.set_column_block(ColumnBlockId(3), CommitVersion(1), Some(partitioned_series_block(3, 7, 0, eu)));

	let scoped =
		cat.list_column_blocks_for_series_partition_at(SeriesId::persistent(7), us, CommitVersion(1)).unwrap();
	assert_eq!(scoped.len(), 2);
	assert_eq!(
		cat.list_column_blocks_for_series_at(SeriesId::persistent(7), CommitVersion(1)).unwrap().len(),
		3,
		"the unscoped listing still spans every partition"
	);
}

#[test]
fn two_partitions_of_one_bucket_do_not_evict_each_other() {
	let cat = CatalogCache::new();
	let us = partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap();
	let eu = partition_of_exact_values(&[Value::Utf8("eu".to_string())]).unwrap();
	cat.set_column_block(ColumnBlockId(1), CommitVersion(1), Some(partitioned_series_block(1, 7, 100, us)));
	cat.set_column_block(ColumnBlockId(2), CommitVersion(1), Some(partitioned_series_block(2, 7, 100, eu)));

	assert_eq!(cat.list_column_blocks_for_series_at(SeriesId::persistent(7), CommitVersion(1)).unwrap().len(), 2);
}

#[test]
fn delete_removes_secondary_indexes() {
	let cat = CatalogCache::new();
	cat.set_column_block(ColumnBlockId(1), CommitVersion(1), Some(series_block(1, 7, 100)));
	assert_eq!(cat.list_column_blocks_for_series_at(SeriesId::persistent(7), CommitVersion(1)).unwrap().len(), 1);
	cat.set_column_block(ColumnBlockId(1), CommitVersion(2), None);
	assert!(cat.list_column_blocks_for_series_at(SeriesId::persistent(7), CommitVersion(2)).unwrap().is_empty());
}

#[test]
fn a_reader_older_than_a_removal_gets_no_cached_list() {
	// The list must refuse an older reader, otherwise that reader silently loses the removed block.
	let cat = CatalogCache::new();
	let us = partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap();
	cat.set_column_block(ColumnBlockId(1), CommitVersion(1), Some(partitioned_series_block(1, 7, 0, us.clone())));
	cat.set_column_block(ColumnBlockId(2), CommitVersion(1), Some(partitioned_series_block(2, 7, 100, us.clone())));
	cat.set_column_block(ColumnBlockId(1), CommitVersion(2), None);

	assert!(cat.list_column_blocks_for_series_at(SeriesId::persistent(7), CommitVersion(1)).is_none());
	assert!(cat
		.list_column_blocks_for_series_partition_at(SeriesId::persistent(7), us.clone(), CommitVersion(1))
		.is_none());
	assert_eq!(cat.list_column_blocks_for_series_at(SeriesId::persistent(7), CommitVersion(2)).unwrap().len(), 1);
	assert_eq!(
		cat.list_column_blocks_for_series_partition_at(SeriesId::persistent(7), us, CommitVersion(2))
			.unwrap()
			.len(),
		1
	);
}

#[test]
fn historical_query_sees_pre_delete_value() {
	let cat = CatalogCache::new();
	cat.set_column_block(ColumnBlockId(1), CommitVersion(1), Some(series_block(1, 7, 100)));
	cat.set_column_block(ColumnBlockId(1), CommitVersion(2), None);

	assert!(cat.find_column_block_at(ColumnBlockId(1), CommitVersion(1)).is_some());
	assert!(cat.find_column_block_at(ColumnBlockId(1), CommitVersion(2)).is_none());
}

#[test]
fn version_below_insert_returns_none() {
	let cat = CatalogCache::new();
	cat.set_column_block(ColumnBlockId(1), CommitVersion(10), Some(series_block(1, 7, 0)));

	assert!(cat.find_column_block_at(ColumnBlockId(1), CommitVersion(5)).is_none());
	assert!(cat.find_column_block_at(ColumnBlockId(1), CommitVersion(10)).is_some());
	assert!(cat.find_column_block_at(ColumnBlockId(1), CommitVersion(20)).is_some());
}

#[test]
fn list_for_series_isolates_per_series() {
	let cat = CatalogCache::new();
	cat.set_column_block(ColumnBlockId(1), CommitVersion(1), Some(series_block(1, 7, 0)));
	cat.set_column_block(ColumnBlockId(2), CommitVersion(1), Some(series_block(2, 7, 100)));
	cat.set_column_block(ColumnBlockId(3), CommitVersion(1), Some(series_block(3, 8, 0)));

	let s7 = cat.list_column_blocks_for_series_at(SeriesId::persistent(7), CommitVersion(1)).unwrap();
	let s8 = cat.list_column_blocks_for_series_at(SeriesId::persistent(8), CommitVersion(1)).unwrap();
	assert_eq!(s7.len(), 2);
	assert_eq!(s8.len(), 1);
}

#[test]
fn find_returns_latest_matching_version() {
	let cat = CatalogCache::new();
	let mut v1 = series_block(1, 7, 100);
	v1.row_count = 10;
	let mut v2 = series_block(1, 7, 100);
	v2.row_count = 99;
	cat.set_column_block(ColumnBlockId(1), CommitVersion(1), Some(v1));
	cat.set_column_block(ColumnBlockId(1), CommitVersion(2), Some(v2));

	let latest = cat.find_column_block_at(ColumnBlockId(1), CommitVersion(2)).expect("present");
	assert_eq!(latest.row_count, 99);
}

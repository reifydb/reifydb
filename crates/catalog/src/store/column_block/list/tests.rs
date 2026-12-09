// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockSource},
		id::{
			buffer::SeriesId,
			object::{NamespaceId, TableId},
		},
	},
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{Value, datetime::DateTime, partition::Partition};

use crate::{CatalogStore, store::column_block::create::ColumnBlockToCreate};

fn partitioned_series_to_create(series: u64, bucket_start: u64, partition: Partition) -> ColumnBlockToCreate {
	ColumnBlockToCreate {
		namespace: NamespaceId(1),
		source: ColumnBlockSource::Series {
			series_id: SeriesId(series),
			partition: Some(partition),
			start: bucket_start,
			end: bucket_start + 100,
		},
		row_count: 0,
		partition_values: Vec::new(),
		newest_updated_at: DateTime::default(),
	}
}

fn series_to_create(series: u64, bucket_start: u64) -> ColumnBlockToCreate {
	ColumnBlockToCreate {
		namespace: NamespaceId(1),
		source: ColumnBlockSource::Series {
			series_id: SeriesId(series),
			partition: None,
			start: bucket_start,
			end: bucket_start + 100,
		},
		row_count: 0,
		partition_values: Vec::new(),
		newest_updated_at: DateTime::default(),
	}
}

fn table_to_create(table: u64, commit_version: u64) -> ColumnBlockToCreate {
	ColumnBlockToCreate {
		namespace: NamespaceId(1),
		source: ColumnBlockSource::Table {
			table_id: TableId(table),
			commit_version: CommitVersion(commit_version),
		},
		row_count: 0,
		partition_values: Vec::new(),
		newest_updated_at: DateTime::default(),
	}
}

fn series_bucket_starts(snaps: &[ColumnBlock]) -> Vec<u64> {
	snaps.iter()
		.map(|s| match s.source {
			ColumnBlockSource::Series {
				start,
				..
			} => start,
		})
		.collect()
}

#[test]
fn test_list_column_blocks_for_series_empty() {
	let mut txn = create_test_admin_transaction();
	let result =
		CatalogStore::list_column_blocks_for_series(&mut Transaction::Admin(&mut txn), SeriesId(1)).unwrap();
	assert!(result.is_empty());
}

#[test]
fn test_list_column_blocks_for_series_orders_by_bucket_start() {
	let mut txn = create_test_admin_transaction();

	CatalogStore::create_column_block(&mut txn, series_to_create(7, 200)).unwrap();
	CatalogStore::create_column_block(&mut txn, series_to_create(7, 0)).unwrap();
	CatalogStore::create_column_block(&mut txn, series_to_create(7, 100)).unwrap();

	let result =
		CatalogStore::list_column_blocks_for_series(&mut Transaction::Admin(&mut txn), SeriesId(7)).unwrap();

	assert_eq!(result.len(), 3);
	assert_eq!(series_bucket_starts(&result), vec![0u64, 100, 200]);
}

#[test]
fn test_list_column_blocks_for_series_isolates_by_series() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_column_block(&mut txn, series_to_create(1, 0)).unwrap();
	CatalogStore::create_column_block(&mut txn, series_to_create(2, 0)).unwrap();
	CatalogStore::create_column_block(&mut txn, series_to_create(2, 100)).unwrap();

	let s1 = CatalogStore::list_column_blocks_for_series(&mut Transaction::Admin(&mut txn), SeriesId(1)).unwrap();
	let s2 = CatalogStore::list_column_blocks_for_series(&mut Transaction::Admin(&mut txn), SeriesId(2)).unwrap();
	assert_eq!(s1.len(), 1);
	assert_eq!(s2.len(), 2);
}

#[test]
fn test_partition_scoped_listing_reads_only_its_own_partition() {
	let mut txn = create_test_admin_transaction();
	let us = Partition::of(&[Value::Utf8("us".to_string())]);
	let eu = Partition::of(&[Value::Utf8("eu".to_string())]);
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(7, 0, us)).unwrap();
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(7, 100, us)).unwrap();
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(7, 0, eu)).unwrap();

	let scoped = CatalogStore::list_column_blocks_for_series_partition(
		&mut Transaction::Admin(&mut txn),
		SeriesId(7),
		us,
	)
	.unwrap();
	assert_eq!(series_bucket_starts(&scoped), vec![0u64, 100]);

	let all = CatalogStore::list_column_blocks_for_series(&mut Transaction::Admin(&mut txn), SeriesId(7)).unwrap();
	assert_eq!(all.len(), 3, "the unscoped listing still spans every partition");
}

#[test]
fn test_partition_scoped_listing_orders_by_bucket_start() {
	let mut txn = create_test_admin_transaction();
	let us = Partition::of(&[Value::Utf8("us".to_string())]);
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(7, 200, us)).unwrap();
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(7, 0, us)).unwrap();
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(7, 100, us)).unwrap();

	let scoped = CatalogStore::list_column_blocks_for_series_partition(
		&mut Transaction::Admin(&mut txn),
		SeriesId(7),
		us,
	)
	.unwrap();
	assert_eq!(series_bucket_starts(&scoped), vec![0u64, 100, 200]);
}

#[test]
fn test_list_column_blocks_for_table_orders_by_read_version() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_column_block(&mut txn, table_to_create(50, 12)).unwrap();
	CatalogStore::create_column_block(&mut txn, table_to_create(50, 5)).unwrap();
	CatalogStore::create_column_block(&mut txn, table_to_create(50, 8)).unwrap();

	let result =
		CatalogStore::list_column_blocks_for_table(&mut Transaction::Admin(&mut txn), TableId(50)).unwrap();

	assert_eq!(result.len(), 3);
	let versions: Vec<CommitVersion> = result.iter().map(|s| s.read_version()).collect();
	assert_eq!(versions, vec![CommitVersion(5), CommitVersion(8), CommitVersion(12)]);
}

#[test]
fn test_list_column_blocks_for_table_empty() {
	let mut txn = create_test_admin_transaction();
	let result =
		CatalogStore::list_column_blocks_for_table(&mut Transaction::Admin(&mut txn), TableId(99)).unwrap();
	assert!(result.is_empty());
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		column_block::ColumnBlockSource,
		id::{
			buffer::SeriesId,
			column::ColumnBlockId,
			object::{NamespaceId, TableId},
		},
	},
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{Value, partition::Partition};

use crate::{CatalogStore, store::column_block::create::ColumnBlockToCreate};

fn partitioned_series_to_create(
	series: u64,
	bucket_start: u64,
	partition: Partition,
	region: &str,
) -> ColumnBlockToCreate {
	ColumnBlockToCreate {
		namespace: NamespaceId(1),
		source: ColumnBlockSource::Series {
			series_id: SeriesId(series),
			partition: Some(partition),
			start: bucket_start,
			end: bucket_start + 100,
		},
		row_count: 0,
		partition_values: vec![Value::Utf8(region.to_string())],
		stats: Vec::new(),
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
		stats: Vec::new(),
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
		stats: Vec::new(),
	}
}

#[test]
fn test_find_column_block_exists() {
	let mut txn = create_test_admin_transaction();
	let created = CatalogStore::create_column_block(&mut txn, table_to_create(101, 7)).unwrap();

	let found = CatalogStore::find_column_block(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("block should exist");

	assert_eq!(found.id, created.id);
	assert_eq!(found.namespace, NamespaceId(1));
	assert_eq!(found.read_version(), CommitVersion(7));
}

#[test]
fn test_find_column_block_not_exists() {
	let mut txn = create_test_admin_transaction();
	let result =
		CatalogStore::find_column_block(&mut Transaction::Admin(&mut txn), ColumnBlockId(999_999)).unwrap();
	assert!(result.is_none());
}

#[test]
fn test_unpartitioned_lookup_does_not_match_a_partitioned_bucket() {
	let mut txn = create_test_admin_transaction();
	let us = Partition::of(&[Value::Utf8("us".to_string())]);
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(202, 1000, us, "us")).unwrap();

	let result = CatalogStore::list_column_blocks_for_series_partition(
		&mut Transaction::Admin(&mut txn),
		SeriesId(202),
		Partition::default(),
	)
	.unwrap();
	assert!(result.is_empty());
}

#[test]
fn test_partition_and_partition_values_and_stats_survive_a_round_trip() {
	let mut txn = create_test_admin_transaction();
	let us = Partition::of(&[Value::Utf8("us".to_string())]);
	let created =
		CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(202, 1000, us, "us")).unwrap();

	let found = CatalogStore::find_column_block(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("block should exist");

	assert_eq!(found.partition_values, vec![Value::Utf8("us".to_string())]);
	match found.source {
		ColumnBlockSource::Series {
			partition,
			..
		} => assert_eq!(partition, Some(us)),
		other => panic!("expected Series source, got {other:?}"),
	}
}

#[test]
fn test_unpartitioned_block_decodes_partition_as_none() {
	let mut txn = create_test_admin_transaction();
	let created = CatalogStore::create_column_block(&mut txn, series_to_create(202, 1000)).unwrap();

	let found = CatalogStore::find_column_block(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("block should exist");

	match found.source {
		ColumnBlockSource::Series {
			partition,
			..
		} => assert_eq!(partition, None),
		other => panic!("expected Series source, got {other:?}"),
	}
}

#[test]
fn test_find_latest_column_block_for_table_picks_max_read_version() {
	let mut txn = create_test_admin_transaction();
	let _older = CatalogStore::create_column_block(&mut txn, table_to_create(50, 5)).unwrap();
	let newer = CatalogStore::create_column_block(&mut txn, table_to_create(50, 12)).unwrap();
	let _middle = CatalogStore::create_column_block(&mut txn, table_to_create(50, 8)).unwrap();

	let latest = CatalogStore::find_latest_column_block_for_table(&mut Transaction::Admin(&mut txn), TableId(50))
		.unwrap()
		.expect("should find latest");

	assert_eq!(latest.id, newer.id);
	assert_eq!(latest.read_version(), CommitVersion(12));
}

#[test]
fn test_find_latest_column_block_for_table_not_exists() {
	let mut txn = create_test_admin_transaction();
	let result = CatalogStore::find_latest_column_block_for_table(&mut Transaction::Admin(&mut txn), TableId(123))
		.unwrap();
	assert!(result.is_none());
}

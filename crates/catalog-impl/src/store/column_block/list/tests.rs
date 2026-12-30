// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::column_block::ColumnBlockToCreate;
use reifydb_model::{
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockSource},
		id::{buffer::SeriesId, object::NamespaceId},
	},
	partition::partition_of_exact_values,
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::{Value, datetime::DateTime, partition::Partition};

use crate::CatalogStore;

fn partitioned_series_to_create(series: u64, bucket_start: u64, partition: Partition) -> ColumnBlockToCreate {
	ColumnBlockToCreate {
		namespace: NamespaceId(1),
		source: ColumnBlockSource::Series {
			series_id: SeriesId::persistent(series),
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

fn series_to_create(series: u64, bucket_start: u64) -> ColumnBlockToCreate {
	ColumnBlockToCreate {
		namespace: NamespaceId(1),
		source: ColumnBlockSource::Series {
			series_id: SeriesId::persistent(series),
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
		CatalogStore::list_column_blocks_for_series(&mut Transaction::Admin(&mut txn), SeriesId::persistent(1))
			.unwrap();
	assert!(result.is_empty());
}

#[test]
fn test_list_column_blocks_for_series_orders_by_bucket_start() {
	let mut txn = create_test_admin_transaction();

	CatalogStore::create_column_block(&mut txn, series_to_create(7, 200)).unwrap();
	CatalogStore::create_column_block(&mut txn, series_to_create(7, 0)).unwrap();
	CatalogStore::create_column_block(&mut txn, series_to_create(7, 100)).unwrap();

	let result =
		CatalogStore::list_column_blocks_for_series(&mut Transaction::Admin(&mut txn), SeriesId::persistent(7))
			.unwrap();

	assert_eq!(result.len(), 3);
	assert_eq!(series_bucket_starts(&result), vec![0u64, 100, 200]);
}

#[test]
fn test_list_column_blocks_for_series_isolates_by_series() {
	let mut txn = create_test_admin_transaction();
	CatalogStore::create_column_block(&mut txn, series_to_create(1, 0)).unwrap();
	CatalogStore::create_column_block(&mut txn, series_to_create(2, 0)).unwrap();
	CatalogStore::create_column_block(&mut txn, series_to_create(2, 100)).unwrap();

	let s1 =
		CatalogStore::list_column_blocks_for_series(&mut Transaction::Admin(&mut txn), SeriesId::persistent(1))
			.unwrap();
	let s2 =
		CatalogStore::list_column_blocks_for_series(&mut Transaction::Admin(&mut txn), SeriesId::persistent(2))
			.unwrap();
	assert_eq!(s1.len(), 1);
	assert_eq!(s2.len(), 2);
}

#[test]
fn test_partition_scoped_listing_reads_only_its_own_partition() {
	let mut txn = create_test_admin_transaction();
	let us = partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap();
	let eu = partition_of_exact_values(&[Value::Utf8("eu".to_string())]).unwrap();
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(7, 0, us.clone())).unwrap();
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(7, 100, us.clone())).unwrap();
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(7, 0, eu)).unwrap();

	let scoped = CatalogStore::list_column_blocks_for_series_partition(
		&mut Transaction::Admin(&mut txn),
		SeriesId::persistent(7),
		us,
	)
	.unwrap();
	assert_eq!(series_bucket_starts(&scoped), vec![0u64, 100]);

	let all =
		CatalogStore::list_column_blocks_for_series(&mut Transaction::Admin(&mut txn), SeriesId::persistent(7))
			.unwrap();
	assert_eq!(all.len(), 3, "the unscoped listing still spans every partition");
}

#[test]
fn test_partition_scoped_listing_orders_by_bucket_start() {
	let mut txn = create_test_admin_transaction();
	let us = partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap();
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(7, 200, us.clone())).unwrap();
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(7, 0, us.clone())).unwrap();
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(7, 100, us.clone())).unwrap();

	let scoped = CatalogStore::list_column_blocks_for_series_partition(
		&mut Transaction::Admin(&mut txn),
		SeriesId::persistent(7),
		us,
	)
	.unwrap();
	assert_eq!(series_bucket_starts(&scoped), vec![0u64, 100, 200]);
}

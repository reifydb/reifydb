// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::column_block::ColumnBlockToCreate;
use reifydb_model::{
	interface::catalog::{
		column_block::{ColumnBlockSource, ColumnStats},
		id::{buffer::SeriesId, column::ColumnBlockId, object::NamespaceId},
	},
	partition::partition_of_exact_values,
	value::stats::ValueRange,
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::{Value, datetime::DateTime, partition::Partition};

use crate::CatalogStore;

fn partitioned_series_to_create(
	series: u64,
	bucket_start: u64,
	partition: Partition,
	region: &str,
) -> ColumnBlockToCreate {
	ColumnBlockToCreate {
		namespace: NamespaceId(1),
		source: ColumnBlockSource::Series {
			series_id: SeriesId::persistent(series),
			partition: Some(partition),
			start: bucket_start,
			end: bucket_start + 100,
		},
		row_count: 0,
		partition_values: vec![Value::Utf8(region.to_string())],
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

#[test]
fn test_find_column_block_exists() {
	let mut txn = create_test_admin_transaction();
	let created = CatalogStore::create_column_block(&mut txn, series_to_create(101, 7)).unwrap();

	let found = CatalogStore::find_column_block(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("block should exist");

	assert_eq!(found.id, created.id);
	assert_eq!(found.namespace, NamespaceId(1));
	assert_eq!(
		found.source,
		ColumnBlockSource::Series {
			series_id: SeriesId::persistent(101),
			partition: None,
			start: 7,
			end: 107,
		}
	);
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
	let us = partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap();
	CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(202, 1000, us, "us")).unwrap();

	let result = CatalogStore::list_column_blocks_for_series_partition(
		&mut Transaction::Admin(&mut txn),
		SeriesId::persistent(202),
		Partition::default(),
	)
	.unwrap();
	assert!(result.is_empty());
}

#[test]
fn test_partition_and_partition_values_and_stats_survive_a_round_trip() {
	let mut txn = create_test_admin_transaction();
	let us = partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap();
	let created =
		CatalogStore::create_column_block(&mut txn, partitioned_series_to_create(202, 1000, us.clone(), "us"))
			.unwrap();

	let found = CatalogStore::find_column_block(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("block should exist");

	assert_eq!(found.partition_values, vec![Value::Utf8("us".to_string())]);
	match found.source {
		ColumnBlockSource::Series {
			partition,
			..
		} => assert_eq!(partition, Some(us)),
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
	}
}

#[test]
fn test_column_stats_survive_a_catalog_round_trip() {
	// Stats lost or reordered on the catalog row would let the scan prune by a range that was never sealed.
	let mut txn = create_test_admin_transaction();
	let stats = vec![
		ColumnStats {
			column: "block_number".to_string(),
			range: ValueRange {
				min: Value::Uint64(21_000_000),
				max: Value::Uint64(21_000_099),
			},
		},
		ColumnStats {
			column: "block_time".to_string(),
			range: ValueRange {
				min: Value::DateTime(DateTime::from_nanos(1_000)),
				max: Value::DateTime(DateTime::from_nanos(9_000)),
			},
		},
	];
	let to_create = ColumnBlockToCreate {
		stats: stats.clone(),
		..series_to_create(303, 0)
	};
	let created = CatalogStore::create_column_block(&mut txn, to_create).unwrap();
	let found = CatalogStore::find_column_block(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("block should exist");
	assert_eq!(found.stats, stats);
	assert_eq!(found.find_stats("block_time"), Some(&stats[1].range));
	assert_eq!(found.find_stats("other"), None);
	let listed = CatalogStore::list_column_blocks(&mut Transaction::Admin(&mut txn)).unwrap();
	assert_eq!(listed.iter().find(|block| block.id == created.id).map(|block| &block.stats), Some(&stats));
}

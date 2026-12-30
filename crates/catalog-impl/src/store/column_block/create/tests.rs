// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::column_block::ColumnBlockToCreate;
use reifydb_model::interface::catalog::{
	column_block::ColumnBlockSource,
	id::{buffer::SeriesId, object::NamespaceId},
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::datetime::DateTime;

use crate::CatalogStore;

#[test]
fn test_create_series_bucket_column_block() {
	let mut txn = create_test_admin_transaction();

	let block = CatalogStore::create_column_block(
		&mut txn,
		ColumnBlockToCreate {
			namespace: NamespaceId(1),
			source: ColumnBlockSource::Series {
				series_id: SeriesId::persistent(202),
				partition: None,
				start: 1000,
				end: 1100,
			},
			row_count: 50,
			partition_values: Vec::new(),
			newest_time: DateTime::default(),
			stats: Vec::new(),
		},
	)
	.unwrap();

	assert!(block.id.0 > 0);
	match block.source {
		ColumnBlockSource::Series {
			start,
			end,
			..
		} => assert_eq!((start, end), (1000, 1100)),
	}
}

#[test]
fn a_column_block_of_a_volatile_series_keeps_the_durability() {
	// Without the durability byte in the block row a reloaded block points at a persistent series that never
	// existed.
	let mut txn = create_test_admin_transaction();
	let series_id = SeriesId::volatile(203);

	let created = CatalogStore::create_column_block(
		&mut txn,
		ColumnBlockToCreate {
			namespace: NamespaceId(1),
			source: ColumnBlockSource::Series {
				series_id,
				partition: None,
				start: 1000,
				end: 1100,
			},
			row_count: 50,
			partition_values: Vec::new(),
			newest_time: DateTime::default(),
			stats: Vec::new(),
		},
	)
	.unwrap();

	let found = CatalogStore::find_column_block(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("the block is stored");
	match found.source {
		ColumnBlockSource::Series {
			series_id: stored,
			..
		} => assert_eq!(stored, series_id),
	}
}

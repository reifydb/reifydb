// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::column_block::ColumnBlockToCreate;
use reifydb_model::{
	interface::catalog::{
		column_block::ColumnBlockSource,
		id::{buffer::SeriesId, column::ColumnBlockId, object::NamespaceId},
	},
	key::column::SeriesColumnBlockKey,
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::{datetime::DateTime, partition::Partition};

use crate::CatalogStore;

#[test]
fn test_drop_series_bucket_column_block_removes_link_row() {
	let mut txn = create_test_admin_transaction();
	let created = CatalogStore::create_column_block(
		&mut txn,
		ColumnBlockToCreate {
			namespace: NamespaceId(1),
			source: ColumnBlockSource::Series {
				series_id: SeriesId::persistent(202),
				partition: None,
				start: 1000,
				end: 1100,
			},
			row_count: 0,
			partition_values: Vec::new(),
			newest_time: DateTime::default(),
			stats: Vec::new(),
		},
	)
	.unwrap();

	let link_pre = txn
		.get(&[SeriesColumnBlockKey::new(SeriesId::persistent(202), Partition::default(), created.id).into()])
		.unwrap()
		.pop()
		.flatten();
	assert!(link_pre.is_some());

	CatalogStore::drop_column_block(&mut txn, created.id).unwrap();

	let found = CatalogStore::find_column_block(&mut Transaction::Admin(&mut txn), created.id).unwrap();
	assert!(found.is_none());

	let link_post = txn
		.get(&[SeriesColumnBlockKey::new(SeriesId::persistent(202), Partition::default(), created.id).into()])
		.unwrap()
		.pop()
		.flatten();
	assert!(link_post.is_none(), "series link row should be removed");
}

#[test]
fn test_drop_nonexistent_column_block_succeeds() {
	let mut txn = create_test_admin_transaction();
	let result = CatalogStore::drop_column_block(&mut txn, ColumnBlockId(999_999));
	assert!(result.is_ok(), "drop of non-existent block must not error: {:?}", result.err());
}

#[test]
fn test_drop_does_not_affect_other_blocks() {
	let mut txn = create_test_admin_transaction();
	let kept = CatalogStore::create_column_block(
		&mut txn,
		ColumnBlockToCreate {
			namespace: NamespaceId(1),
			source: ColumnBlockSource::Series {
				series_id: SeriesId::persistent(50),
				partition: None,
				start: 0,
				end: 100,
			},
			row_count: 0,
			partition_values: Vec::new(),
			newest_time: DateTime::default(),
			stats: Vec::new(),
		},
	)
	.unwrap();
	let dropped = CatalogStore::create_column_block(
		&mut txn,
		ColumnBlockToCreate {
			namespace: NamespaceId(1),
			source: ColumnBlockSource::Series {
				series_id: SeriesId::persistent(50),
				partition: None,
				start: 100,
				end: 200,
			},
			row_count: 0,
			partition_values: Vec::new(),
			newest_time: DateTime::default(),
			stats: Vec::new(),
		},
	)
	.unwrap();

	CatalogStore::drop_column_block(&mut txn, dropped.id).unwrap();

	let still_present = CatalogStore::find_column_block(&mut Transaction::Admin(&mut txn), kept.id).unwrap();
	assert!(still_present.is_some(), "untouched block should remain");
}

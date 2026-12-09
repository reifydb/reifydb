// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		column_block::ColumnBlockSource,
		id::{
			buffer::SeriesId,
			object::{NamespaceId, TableId},
		},
	},
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_value::value::datetime::DateTime;

use crate::{CatalogStore, store::column_block::create::ColumnBlockToCreate};

#[test]
fn test_create_table_column_block() {
	let mut txn = create_test_admin_transaction();

	let block = CatalogStore::create_column_block(
		&mut txn,
		ColumnBlockToCreate {
			namespace: NamespaceId(1),
			source: ColumnBlockSource::Table {
				table_id: TableId(101),
				commit_version: CommitVersion(7),
			},
			row_count: 42,
			partition_values: Vec::new(),
			newest_updated_at: DateTime::default(),
		},
	)
	.unwrap();

	assert!(block.id.0 > 0);
	assert_eq!(block.namespace, NamespaceId(1));
	assert_eq!(block.row_count, 42);
	assert_eq!(block.read_version(), CommitVersion(7));
}

#[test]
fn test_create_series_bucket_column_block() {
	let mut txn = create_test_admin_transaction();

	let block = CatalogStore::create_column_block(
		&mut txn,
		ColumnBlockToCreate {
			namespace: NamespaceId(1),
			source: ColumnBlockSource::Series {
				series_id: SeriesId(202),
				partition: None,
				start: 1000,
				end: 1100,
			},
			row_count: 50,
			partition_values: Vec::new(),
			newest_updated_at: DateTime::default(),
		},
	)
	.unwrap();

	assert!(block.id.0 > 0);
	assert_eq!(block.source.series_range(), Some((1000, 1100)));
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::CommitVersion,
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockSource},
		id::{
			column::ColumnBlockId,
			object::{NamespaceId, TableId},
			routine::MigrationId,
		},
		migration::Migration,
	},
};
use reifydb_value::{util::hash::Hash128, value::datetime::DateTime};

use super::{Change, OperationType, TransactionalCatalogChanges};

#[test]
fn column_block_changes_alone_are_not_a_catalog_change() {
	let mut changes = TransactionalCatalogChanges::default();
	assert!(!changes.has_catalog_changes(), "an empty change set has no catalog change");

	changes.add_column_block_change(Change {
		pre: None,
		post: Some(ColumnBlock {
			id: ColumnBlockId(1),
			namespace: NamespaceId(1),
			source: ColumnBlockSource::Table {
				table_id: TableId(1),
				commit_version: CommitVersion(1),
			},
			row_count: 0,
			partition_values: Vec::new(),
			newest_updated_at: DateTime::default(),
		}),
		op: OperationType::Create,
	});
	assert!(!changes.has_catalog_changes(), "a column block change alone must not count as a catalog change");

	changes.add_migration_change(Change {
		pre: None,
		post: Some(Migration {
			id: MigrationId(1),
			name: "m".to_string(),
			body: String::new(),
			rollback_body: None,
			hash: Hash128(0),
		}),
		op: OperationType::Create,
	});
	assert!(changes.has_catalog_changes(), "any tracked change other than a column block is a catalog change");
}

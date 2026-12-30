// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackColumnBlockChangeOperations, column_block::ColumnBlock, id::column::ColumnBlockId,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalColumnBlockChanges,
		entry::{Change, OperationType},
		history::History,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackColumnBlockChangeOperations for AdminTransaction {
	fn track_column_block_created(&mut self, block: ColumnBlock) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(block),
			op: OperationType::Create,
		};
		self.changes.add_column_block_change(change);
		Ok(())
	}

	fn track_column_block_deleted(&mut self, block: ColumnBlock) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(block),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_column_block_change(change);
		Ok(())
	}
}

impl TransactionalColumnBlockChanges for AdminTransaction {
	fn find_column_block(&self, id: ColumnBlockId) -> Option<&ColumnBlock> {
		self.changes.column_block.find_latest(|block| block.id, id)
	}

	fn is_column_block_deleted(&self, id: ColumnBlockId) -> bool {
		self.changes.column_block.is_gone(|block| block.id, id)
	}
}

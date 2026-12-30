// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	column_block::{ColumnBlock, ColumnBlockSource, ColumnStats},
	id::{buffer::SeriesId, column::ColumnBlockId, object::NamespaceId},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, partition::Partition},
};

#[derive(Debug, Clone)]
pub struct ColumnBlockToCreate {
	pub namespace: NamespaceId,
	pub source: ColumnBlockSource,
	pub row_count: u64,
	pub partition_values: Vec<Value>,
	pub newest_time: DateTime,
	pub stats: Vec<ColumnStats>,
}

pub trait ColumnBlockCatalog {
	fn find_column_block(
		&self,
		txn: &mut Transaction<'_>,
		id: ColumnBlockId,
	) -> Result<Option<ColumnBlock>, ValueError>;

	fn list_column_blocks(&self, txn: &mut Transaction<'_>) -> Result<Vec<ColumnBlock>, ValueError>;

	fn list_column_blocks_for_series(
		&self,
		txn: &mut Transaction<'_>,
		series_id: SeriesId,
	) -> Result<Vec<ColumnBlock>, ValueError>;

	fn list_column_blocks_for_series_partition(
		&self,
		txn: &mut Transaction<'_>,
		series_id: SeriesId,
		partition: Partition,
	) -> Result<Vec<ColumnBlock>, ValueError>;

	fn create_column_block(
		&self,
		txn: &mut AdminTransaction,
		to_create: ColumnBlockToCreate,
	) -> Result<ColumnBlock, ValueError>;

	fn drop_column_block(&self, txn: &mut AdminTransaction, id: ColumnBlockId) -> Result<(), ValueError>;
}

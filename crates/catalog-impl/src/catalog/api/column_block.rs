// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::column_block::{ColumnBlockCatalog, ColumnBlockToCreate};
use reifydb_model::interface::catalog::{
	column_block::ColumnBlock,
	id::{buffer::SeriesId, column::ColumnBlockId},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::catalog::CatalogImpl;

impl ColumnBlockCatalog for CatalogImpl {
	fn find_column_block(
		&self,
		txn: &mut Transaction<'_>,
		id: ColumnBlockId,
	) -> Result<Option<ColumnBlock>, ValueError> {
		CatalogImpl::find_column_block(self, txn, id)
	}

	fn list_column_blocks(&self, txn: &mut Transaction<'_>) -> Result<Vec<ColumnBlock>, ValueError> {
		CatalogImpl::list_column_blocks(self, txn)
	}

	fn list_column_blocks_for_series(
		&self,
		txn: &mut Transaction<'_>,
		series_id: SeriesId,
	) -> Result<Vec<ColumnBlock>, ValueError> {
		CatalogImpl::list_column_blocks_for_series(self, txn, series_id)
	}

	fn list_column_blocks_for_series_partition(
		&self,
		txn: &mut Transaction<'_>,
		series_id: SeriesId,
		partition: Partition,
	) -> Result<Vec<ColumnBlock>, ValueError> {
		CatalogImpl::list_column_blocks_for_series_partition(self, txn, series_id, partition)
	}

	fn create_column_block(
		&self,
		txn: &mut AdminTransaction,
		to_create: ColumnBlockToCreate,
	) -> Result<ColumnBlock, ValueError> {
		CatalogImpl::create_column_block(self, txn, to_create)
	}

	fn drop_column_block(&self, txn: &mut AdminTransaction, id: ColumnBlockId) -> Result<(), ValueError> {
		CatalogImpl::drop_column_block(self, txn, id)
	}
}

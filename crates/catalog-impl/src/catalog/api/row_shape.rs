// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::row_shape::RowShapeCatalog;
use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId, registered::RegisteredRowShape};
use reifydb_model::interface::catalog::{storage::StorageId, table::Table};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl RowShapeCatalog for CatalogImpl {
	fn register_row_shape(
		&self,
		txn: &mut Transaction<'_>,
		owner: StorageId,
		family: RowFamily,
		fields: Vec<RowShapeField>,
	) -> Result<RegisteredRowShape, ValueError> {
		CatalogImpl::register_row_shape(self, txn, owner, family, fields)
	}

	fn find_table_shape(&self, txn: &mut Transaction<'_>, table: &Table) -> Result<RegisteredRowShape, ValueError> {
		CatalogImpl::find_table_shape(self, txn, table)
	}

	fn list_row_shapes(&self, txn: &mut Transaction<'_>) -> Vec<RegisteredRowShape> {
		CatalogImpl::list_row_shapes(self, txn)
	}

	fn get_or_load_row_shape(
		&self,
		id: RowShapeId,
		txn: &mut Transaction<'_>,
	) -> Result<Option<RowShape>, ValueError> {
		CatalogImpl::get_or_load_row_shape(self, id, txn)
	}
}

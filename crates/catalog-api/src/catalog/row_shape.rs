// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId, registered::RegisteredRowShape};
use reifydb_model::interface::catalog::{storage::StorageId, table::Table};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

pub trait RowShapeCatalog {
	fn register_row_shape(
		&self,
		txn: &mut Transaction<'_>,
		owner: StorageId,
		family: RowFamily,
		fields: Vec<RowShapeField>,
	) -> Result<RegisteredRowShape, ValueError>;

	fn find_table_shape(&self, txn: &mut Transaction<'_>, table: &Table) -> Result<RegisteredRowShape, ValueError>;

	fn list_row_shapes(&self, txn: &mut Transaction<'_>) -> Vec<RegisteredRowShape>;

	fn get_or_load_row_shape(
		&self,
		id: RowShapeId,
		txn: &mut Transaction<'_>,
	) -> Result<Option<RowShape>, ValueError>;
}

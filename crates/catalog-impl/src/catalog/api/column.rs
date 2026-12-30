// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::{
	catalog::column::{ColumnCatalog, ColumnInfo},
	error::kind::CatalogObjectKind,
};
use reifydb_model::interface::catalog::{
	column::Column,
	id::column::ColumnId,
	object::ObjectId,
	property::{ColumnProperty, ColumnPropertyKind},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{catalog::CatalogImpl, store::definition::reject_too_many_columns};

impl ColumnCatalog for CatalogImpl {
	fn find_column_by_name(
		&self,
		txn: &mut Transaction<'_>,
		object: ObjectId,
		name: &str,
	) -> Result<Option<Column>, ValueError> {
		CatalogImpl::find_column_by_name(self, txn, object, name)
	}

	fn get_column(&self, txn: &mut Transaction<'_>, column_id: ColumnId) -> Result<Column, ValueError> {
		CatalogImpl::get_column(self, txn, column_id)
	}

	fn list_columns_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<ColumnInfo>, ValueError> {
		CatalogImpl::list_columns_all(self, txn)
	}

	fn create_column_property(
		&self,
		txn: &mut AdminTransaction,
		column: ColumnId,
		policy: ColumnPropertyKind,
	) -> Result<ColumnProperty, ValueError> {
		CatalogImpl::create_column_property(self, txn, column, policy)
	}

	fn reject_too_many_columns(
		&self,
		kind: CatalogObjectKind,
		name: &Fragment,
		count: usize,
	) -> Result<(), ValueError> {
		reject_too_many_columns(kind, name, count)
	}
}

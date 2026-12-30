// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::table::{TableCatalog, TableColumnToCreate, TableToCreate};
use reifydb_codec::row::shape::registered::RegisteredRowShape;
use reifydb_model::interface::catalog::{
	column::Column,
	id::{
		column::ColumnId,
		index::PrimaryKeyId,
		object::{NamespaceId, TableId},
	},
	table::Table,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::catalog::CatalogImpl;

impl TableCatalog for CatalogImpl {
	fn get_or_create_table_shape(
		&self,
		txn: &mut Transaction<'_>,
		table: &Table,
	) -> Result<RegisteredRowShape, ValueError> {
		CatalogImpl::get_or_create_table_shape(self, txn, table)
	}

	fn find_table(&self, txn: &mut Transaction<'_>, id: TableId) -> Result<Option<Table>, ValueError> {
		CatalogImpl::find_table(self, txn, id)
	}

	fn find_table_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Table>, ValueError> {
		CatalogImpl::find_table_by_name(self, txn, namespace, name)
	}

	fn get_table(&self, txn: &mut Transaction<'_>, id: TableId) -> Result<Table, ValueError> {
		CatalogImpl::get_table(self, txn, id)
	}

	fn get_table_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: Fragment,
	) -> Result<Table, ValueError> {
		CatalogImpl::get_table_by_name(self, txn, namespace, name)
	}

	fn create_table(&self, txn: &mut AdminTransaction, to_create: TableToCreate) -> Result<Table, ValueError> {
		CatalogImpl::create_table(self, txn, to_create)
	}

	fn create_table_with_id(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		to_create: TableToCreate,
		column_ids: &[ColumnId],
	) -> Result<Table, ValueError> {
		CatalogImpl::create_table_with_id(self, txn, table_id, to_create, column_ids)
	}

	fn drop_table(&self, txn: &mut AdminTransaction, table: Table) -> Result<(), ValueError> {
		CatalogImpl::drop_table(self, txn, table)
	}

	fn list_tables(&self, txn: &mut Transaction<'_>) -> Result<Vec<Table>, ValueError> {
		CatalogImpl::list_tables(self, txn)
	}

	fn list_columns(&self, txn: &mut Transaction<'_>, table_id: TableId) -> Result<Vec<Column>, ValueError> {
		CatalogImpl::list_columns(self, txn, table_id)
	}

	fn get_table_pk_id(
		&self,
		txn: &mut Transaction<'_>,
		table_id: TableId,
	) -> Result<Option<PrimaryKeyId>, ValueError> {
		CatalogImpl::get_table_pk_id(self, txn, table_id)
	}

	fn add_table_column(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		column: TableColumnToCreate,
		namespace_name: &str,
	) -> Result<Table, ValueError> {
		CatalogImpl::add_table_column(self, txn, table_id, column, namespace_name)
	}

	fn drop_table_column(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		column_name: &str,
		namespace_name: &str,
	) -> Result<Table, ValueError> {
		CatalogImpl::drop_table_column(self, txn, table_id, column_name, namespace_name)
	}

	fn rename_table_column(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		old_name: &str,
		new_name: &str,
		namespace_name: &str,
	) -> Result<Table, ValueError> {
		CatalogImpl::rename_table_column(self, txn, table_id, old_name, new_name, namespace_name)
	}
}

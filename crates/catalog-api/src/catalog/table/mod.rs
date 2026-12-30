// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::registered::RegisteredRowShape;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		column::Column,
		id::{
			column::ColumnId,
			durability::Durability,
			index::PrimaryKeyId,
			object::{NamespaceId, TableId},
		},
		partition::PartitionColumn,
		property::ColumnPropertyKind,
		table::Table,
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, dictionary::DictionaryId},
};

use crate::catalog::name::QualifiedName;

#[derive(Debug, Clone)]
pub struct TableColumnToCreate {
	pub name: Fragment,
	pub fragment: Fragment,
	pub constraint: TypeConstraint,
	pub properties: Vec<ColumnPropertyKind>,
	pub auto_increment: bool,
	pub dictionary_id: Option<DictionaryId>,
}

#[derive(Debug, Clone)]
pub struct TableToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub columns: Vec<TableColumnToCreate>,

	pub primary_key_columns: Option<Vec<String>>,
	pub partition_by: Vec<PartitionColumn>,
	pub time: TimeSource,
	pub durability: Durability,
}

impl TableToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

pub trait TableCatalog {
	fn get_or_create_table_shape(
		&self,
		txn: &mut Transaction<'_>,
		table: &Table,
	) -> Result<RegisteredRowShape, ValueError>;

	fn find_table(&self, txn: &mut Transaction<'_>, id: TableId) -> Result<Option<Table>, ValueError>;

	fn find_table_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Table>, ValueError>;

	fn get_table(&self, txn: &mut Transaction<'_>, id: TableId) -> Result<Table, ValueError>;

	fn get_table_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: Fragment,
	) -> Result<Table, ValueError>;

	fn create_table(&self, txn: &mut AdminTransaction, to_create: TableToCreate) -> Result<Table, ValueError>;

	fn create_table_with_id(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		to_create: TableToCreate,
		column_ids: &[ColumnId],
	) -> Result<Table, ValueError>;

	fn drop_table(&self, txn: &mut AdminTransaction, table: Table) -> Result<(), ValueError>;

	fn list_tables(&self, txn: &mut Transaction<'_>) -> Result<Vec<Table>, ValueError>;

	fn list_columns(&self, txn: &mut Transaction<'_>, table_id: TableId) -> Result<Vec<Column>, ValueError>;

	fn get_table_pk_id(
		&self,
		txn: &mut Transaction<'_>,
		table_id: TableId,
	) -> Result<Option<PrimaryKeyId>, ValueError>;

	fn add_table_column(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		column: TableColumnToCreate,
		namespace_name: &str,
	) -> Result<Table, ValueError>;

	fn drop_table_column(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		column_name: &str,
		namespace_name: &str,
	) -> Result<Table, ValueError>;

	fn rename_table_column(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		old_name: &str,
		new_name: &str,
		namespace_name: &str,
	) -> Result<Table, ValueError>;
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		column::Column,
		id::{
			column::ColumnId,
			durability::Durability,
			object::{NamespaceId, TableId},
		},
		partition::{PartitionColumn, encode_partition_by},
		property::ColumnPropertyKind,
		storage::StorageId,
		table::Table,
	},
	key::{catalog::object::TableKey, namespace::NamespaceTableKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, dictionary::DictionaryId},
};

use crate::{
	CatalogStore,
	store::{
		column::create::ColumnToCreate,
		definition::{
			namespace_name, reject_columns_named_twice, reject_invalid_partition_by, reject_invalid_time,
			reject_too_many_columns,
		},
		sequence::system::SystemSequence,
		table::shape::{table, table_namespace},
	},
};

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
	pub partition_by: Vec<PartitionColumn>,
	pub time: TimeSource,
	pub durability: Durability,
}

use reifydb_value::error::ValueError;

use crate::store::time_source::write_time_source;

impl CatalogStore {
	pub(crate) fn create_table(txn: &mut AdminTransaction, to_create: TableToCreate) -> Result<Table, ValueError> {
		Self::validate_table(&to_create)?;
		let namespace_id = to_create.namespace;
		Self::reject_existing_table(txn, namespace_id, &to_create.name)?;

		let table_id = SystemSequence::next_table_id(txn, to_create.durability)?;
		let name = to_create.name.clone();
		let partition_by = to_create.partition_by.clone();
		let time = to_create.time.clone();
		let columns = Self::insert_columns(txn, table_id, to_create)?;
		Self::finish_table(txn, table_id, namespace_id, name, columns, partition_by, time)
	}

	fn finish_table(
		txn: &mut AdminTransaction,
		table_id: TableId,
		namespace_id: NamespaceId,
		name: Fragment,
		columns: Vec<Column>,
		partition_by: Vec<PartitionColumn>,
		time: TimeSource,
	) -> Result<Table, ValueError> {
		let shape = Self::table_shape(&mut Transaction::Admin(&mut *txn), &columns)?;
		let row_shape =
			Self::register_shape(&mut Transaction::Admin(&mut *txn), StorageId::Table(table_id), shape)?
				.id();
		let table = Table {
			id: table_id,
			namespace: namespace_id,
			name: name.text().to_string(),
			columns,
			row_shape,
			primary_key: None,
			partition_by,
			time,
		};
		Self::store_table(txn, &table)?;
		Self::link_table_to_namespace(txn, namespace_id, table_id, name.text())?;
		Ok(table)
	}

	fn validate_table(to_create: &TableToCreate) -> Result<(), ValueError> {
		reject_invalid_partition_by(CatalogObjectKind::Table, &to_create.name, &to_create.partition_by)?;
		reject_invalid_time(CatalogObjectKind::Table, &to_create.name, &to_create.time)
	}

	#[inline]
	fn reject_existing_table(
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError> {
		let Some(table) = CatalogStore::find_table_by_name(
			&mut Transaction::Admin(&mut *txn),
			namespace_id,
			name.text(),
		)?
		else {
			return Ok(());
		};
		let namespace = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
		Err(CatalogError::AlreadyExists {
			kind: CatalogObjectKind::Table,
			namespace: namespace.name().to_string(),
			name: table.name,
			fragment: name.clone(),
		}
		.into())
	}

	fn store_table(txn: &mut AdminTransaction, table: &Table) -> Result<(), ValueError> {
		let mut row = table::allocate();
		table::set_id(&mut row, table.id.number());
		table::set_namespace(&mut row, u64::from(table.namespace));
		table::set_name(&mut row, &table.name);

		table::set_primary_key(&mut row, 0u64);
		table::set_partition_by(&mut row, encode_partition_by(&table.partition_by));
		write_time_source(&table::SHAPE, &mut row, table::TIME_DOMAIN, table::TS, &table.time);
		table::set_row_shape(&mut row, table.row_shape.0);

		txn.set(vec![(TableKey::new(table.id).into(), row.freeze().into())])?;

		Ok(())
	}

	fn link_table_to_namespace(
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		table: TableId,
		name: &str,
	) -> Result<(), ValueError> {
		let mut row = table_namespace::allocate();
		table_namespace::set_id(&mut row, table.number());
		table_namespace::set_name(&mut row, name);
		txn.set(vec![(NamespaceTableKey::new(namespace, table).into(), row.freeze().into())])?;
		Ok(())
	}

	fn insert_columns(
		txn: &mut AdminTransaction,
		table: TableId,
		to_create: TableToCreate,
	) -> Result<Vec<Column>, ValueError> {
		let namespace_name = namespace_name(txn, to_create.namespace)?;
		reject_too_many_columns(CatalogObjectKind::Table, &to_create.name, to_create.columns.len())?;
		reject_columns_named_twice(
			CatalogObjectKind::Table,
			&namespace_name,
			&to_create.name,
			to_create.columns.iter().map(|column| (&column.name, &column.constraint)),
		)?;
		let mut columns = Vec::with_capacity(to_create.columns.len());
		for column_to_create in to_create.columns.into_iter() {
			columns.push(Self::create_column(
				txn,
				table,
				ColumnToCreate {
					fragment: Some(column_to_create.fragment.clone()),
					namespace_name: namespace_name.clone(),
					object_name: to_create.name.text().to_string(),
					column: column_to_create.name.text().to_string(),
					constraint: column_to_create.constraint.clone(),
					properties: column_to_create.properties.clone(),
					auto_increment: column_to_create.auto_increment,
					dictionary_id: column_to_create.dictionary_id,
				},
			)?);
		}
		Ok(columns)
	}

	pub(crate) fn create_table_with_id(
		txn: &mut AdminTransaction,
		table_id: TableId,
		to_create: TableToCreate,
		column_ids: &[ColumnId],
	) -> Result<Table, ValueError> {
		assert_eq!(column_ids.len(), to_create.columns.len(), "column_ids length must match columns length");
		Self::validate_table(&to_create)?;

		let namespace_id = to_create.namespace;
		let name = to_create.name.clone();
		let partition_by = to_create.partition_by.clone();
		let time = to_create.time.clone();
		let columns = Self::insert_columns_with_ids(txn, table_id, to_create, column_ids)?;
		Self::finish_table(txn, table_id, namespace_id, name, columns, partition_by, time)
	}

	fn insert_columns_with_ids(
		txn: &mut AdminTransaction,
		table: TableId,
		to_create: TableToCreate,
		column_ids: &[ColumnId],
	) -> Result<Vec<Column>, ValueError> {
		reject_too_many_columns(CatalogObjectKind::Table, &to_create.name, to_create.columns.len())?;
		let mut columns = Vec::with_capacity(column_ids.len());
		for (column_to_create, &col_id) in to_create.columns.into_iter().zip(column_ids.iter()) {
			columns.push(Self::create_column_with_id(
				txn,
				col_id,
				table,
				ColumnToCreate {
					fragment: Some(column_to_create.fragment.clone()),
					namespace_name: String::new(),
					object_name: String::new(),
					column: column_to_create.name.text().to_string(),
					constraint: column_to_create.constraint.clone(),
					properties: column_to_create.properties.clone(),
					auto_increment: column_to_create.auto_increment,
					dictionary_id: column_to_create.dictionary_id,
				},
			)?);
		}
		Ok(columns)
	}
}

#[cfg(test)]
mod tests;

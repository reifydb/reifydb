// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, registered::RegisteredRowShape};
use reifydb_core::{
	common::TimeSource,
	interface::catalog::{
		change::CatalogTrackTableChangeOperations,
		column::{Column, ColumnIndex},
		id::{
			column::ColumnId,
			index::PrimaryKeyId,
			object::{NamespaceId, TableId},
		},
		object::ObjectId,
		partition::PartitionColumn,
		property::ColumnPropertyKind,
		table::Table,
	},
	internal,
};
use reifydb_transaction::{
	change::TransactionalTableChanges,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, dictionary::DictionaryId},
};
use tracing::{instrument, warn};

use crate::{
	CatalogStore,
	catalog::{Catalog, name::QualifiedName},
	error::{CatalogError, CatalogObjectKind, NameKind},
	store::{
		column::create::ColumnToCreate,
		primary_key::create::PrimaryKeyToCreate,
		table::create::{TableColumnToCreate as StoreTableColumnToCreate, TableToCreate as StoreTableToCreate},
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

	pub primary_key_columns: Option<Vec<String>>,
	pub partition_by: Vec<PartitionColumn>,
	pub time: TimeSource,
}

impl TableToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

impl From<TableColumnToCreate> for StoreTableColumnToCreate {
	fn from(col: TableColumnToCreate) -> Self {
		StoreTableColumnToCreate {
			name: col.name,
			fragment: col.fragment,
			constraint: col.constraint,
			properties: col.properties,
			auto_increment: col.auto_increment,
			dictionary_id: col.dictionary_id,
		}
	}
}

impl From<TableToCreate> for StoreTableToCreate {
	fn from(to_create: TableToCreate) -> Self {
		StoreTableToCreate {
			name: to_create.name,
			namespace: to_create.namespace,
			columns: to_create.columns.into_iter().map(|c| c.into()).collect(),
			partition_by: to_create.partition_by,
			time: to_create.time,
		}
	}
}

impl Catalog {
	pub fn get_or_create_table_shape(
		&self,
		txn: &mut Transaction<'_>,
		table: &Table,
	) -> Result<RegisteredRowShape, ValueError> {
		let fields = self.column_shape_fields(txn, &table.columns)?;
		self.get_or_create_row_shape(txn, RowFamily::Table, fields)
	}

	#[instrument(name = "catalog::table::find", level = "trace", skip(self, txn))]
	pub fn find_table(&self, txn: &mut Transaction<'_>, id: TableId) -> Result<Option<Table>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(table) = self.cache.find_table_at(id, cmd.version()) {
					return Ok(Some(table));
				}

				if let Some(table) = CatalogStore::find_table(&mut Transaction::Command(&mut *cmd), id)?
				{
					warn!("Table with ID {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(table));
				}

				Ok(None)
			}
			Transaction::Admin(admin) => {
				if let Some(table) = TransactionalTableChanges::find_table(admin, id) {
					return Ok(Some(table.clone()));
				}

				if TransactionalTableChanges::is_table_deleted(admin, id) {
					return Ok(None);
				}

				if let Some(table) = self.cache.find_table_at(id, admin.version()) {
					return Ok(Some(table));
				}

				if let Some(table) = CatalogStore::find_table(&mut Transaction::Admin(&mut *admin), id)?
				{
					warn!("Table with ID {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(table));
				}

				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(table) = self.cache.find_table_at(id, qry.version()) {
					return Ok(Some(table));
				}

				if let Some(table) = CatalogStore::find_table(&mut Transaction::Query(&mut *qry), id)? {
					warn!("Table with ID {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(table));
				}

				Ok(None)
			}
			Transaction::Test(mut t) => {
				if let Some(table) = TransactionalTableChanges::find_table(t.inner, id) {
					return Ok(Some(table.clone()));
				}
				if TransactionalTableChanges::is_table_deleted(t.inner, id) {
					return Ok(None);
				}
				if let Some(table) =
					CatalogStore::find_table(&mut Transaction::Test(Box::new(t.reborrow())), id)?
				{
					return Ok(Some(table));
				}
				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::table::find_by_name", level = "trace", skip(self, txn, name))]
	pub fn find_table_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Table>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(table) = self.cache.find_table_by_name_at(namespace, name, cmd.version()) {
					return Ok(Some(table));
				}

				if let Some(table) = CatalogStore::find_table_by_name(
					&mut Transaction::Command(&mut *cmd),
					namespace,
					name,
				)? {
					warn!(
						"Table '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(table));
				}

				Ok(None)
			}
			Transaction::Admin(admin) => {
				if let Some(table) =
					TransactionalTableChanges::find_table_by_name(admin, namespace, name)
				{
					return Ok(Some(table.clone()));
				}

				if TransactionalTableChanges::is_table_deleted_by_name(admin, namespace, name) {
					return Ok(None);
				}

				if let Some(table) = self.cache.find_table_by_name_at(namespace, name, admin.version())
				{
					return Ok(Some(table));
				}

				if let Some(table) = CatalogStore::find_table_by_name(
					&mut Transaction::Admin(&mut *admin),
					namespace,
					name,
				)? {
					warn!(
						"Table '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(table));
				}

				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(table) = self.cache.find_table_by_name_at(namespace, name, qry.version()) {
					return Ok(Some(table));
				}

				if let Some(table) = CatalogStore::find_table_by_name(
					&mut Transaction::Query(&mut *qry),
					namespace,
					name,
				)? {
					warn!(
						"Table '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(table));
				}

				Ok(None)
			}
			Transaction::Test(mut t) => {
				if let Some(table) =
					TransactionalTableChanges::find_table_by_name(t.inner, namespace, name)
				{
					return Ok(Some(table.clone()));
				}
				if TransactionalTableChanges::is_table_deleted_by_name(t.inner, namespace, name) {
					return Ok(None);
				}
				if let Some(table) = CatalogStore::find_table_by_name(
					&mut Transaction::Test(Box::new(t.reborrow())),
					namespace,
					name,
				)? {
					return Ok(Some(table));
				}
				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::table::get", level = "trace", skip(self, txn))]
	pub fn get_table(&self, txn: &mut Transaction<'_>, id: TableId) -> Result<Table, ValueError> {
		self.find_table(txn, id)?.ok_or_else(|| {
			error!(internal!(
				"Table with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				id
			))
		})
	}

	#[instrument(name = "catalog::table::get_by_name", level = "trace", skip(self, txn, name))]
	pub fn get_table_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl Into<Fragment> + Send,
	) -> Result<Table, ValueError> {
		let name = name.into();

		let namespace_name = self
			.find_namespace(txn, namespace)?
			.map(|ns| ns.name().to_string())
			.unwrap_or_else(|| format!("namespace_{}", namespace));

		self.find_table_by_name(txn, namespace, name.text())?.ok_or_else(|| {
			CatalogError::NotFound {
				kind: CatalogObjectKind::Table,
				namespace: namespace_name,
				name: name.text().to_string(),
				fragment: name.clone(),
			}
			.into()
		})
	}

	#[instrument(name = "catalog::table::create", level = "info", skip(self, txn, to_create))]
	pub fn create_table(&self, txn: &mut AdminTransaction, to_create: TableToCreate) -> Result<Table, ValueError> {
		self.reject_name_taken(&mut Transaction::Admin(&mut *txn), to_create.qualified(), NameKind::Table)?;
		let pk_columns = to_create.primary_key_columns.clone();
		let table = CatalogStore::create_table(txn, to_create.into())?;
		self.finalize_created_table(txn, table, pk_columns)
	}

	pub fn create_table_with_id(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		to_create: TableToCreate,
		column_ids: &[ColumnId],
	) -> Result<Table, ValueError> {
		let pk_columns = to_create.primary_key_columns.clone();
		let table = CatalogStore::create_table_with_id(txn, table_id, to_create.into(), column_ids)?;
		self.finalize_created_table(txn, table, pk_columns)
	}

	#[inline]
	fn finalize_created_table(
		&self,
		txn: &mut AdminTransaction,
		table: Table,
		pk_columns: Option<Vec<String>>,
	) -> Result<Table, ValueError> {
		txn.track_table_created(table.clone())?;
		self.get_or_create_table_shape(&mut Transaction::Admin(&mut *txn), &table)?;

		let Some(pk_columns) = pk_columns else {
			return Ok(table);
		};
		let column_ids = resolve_pk_column_ids(&mut Transaction::Admin(&mut *txn), &table, &pk_columns)?;
		CatalogStore::create_primary_key(
			txn,
			PrimaryKeyToCreate {
				object: ObjectId::Table(table.id),
				column_ids,
			},
		)?;
		CatalogStore::get_table(&mut Transaction::Admin(&mut *txn), table.id)
	}

	#[instrument(name = "catalog::table::drop", level = "info", skip(self, txn))]
	pub fn drop_table(&self, txn: &mut AdminTransaction, table: Table) -> Result<(), ValueError> {
		CatalogStore::drop_table(txn, table.id)?;
		txn.track_table_deleted(table)?;
		Ok(())
	}

	#[instrument(name = "catalog::table::list", level = "trace", skip(self, txn))]
	pub fn list_tables(&self, txn: &mut Transaction<'_>) -> Result<Vec<Table>, ValueError> {
		CatalogStore::list_tables(txn)
	}

	#[instrument(name = "catalog::table::list_columns", level = "trace", skip(self, txn))]
	pub fn list_columns(&self, txn: &mut Transaction<'_>, table_id: TableId) -> Result<Vec<Column>, ValueError> {
		CatalogStore::list_columns(txn, table_id)
	}

	#[instrument(name = "catalog::table::get_pk_id", level = "trace", skip(self, txn))]
	pub fn get_table_pk_id(
		&self,
		txn: &mut Transaction<'_>,
		table_id: TableId,
	) -> Result<Option<PrimaryKeyId>, ValueError> {
		CatalogStore::get_table_pk_id(txn, table_id)
	}

	#[instrument(name = "catalog::table::add_column", level = "info", skip(self, txn, column))]
	pub fn add_table_column(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		column: TableColumnToCreate,
		namespace_name: &str,
	) -> Result<Table, ValueError> {
		let post = alter_table_with_tracking(txn, table_id, |txn, pre| {
			let index = ColumnIndex(pre.columns.len() as u8);
			CatalogStore::create_column(
				txn,
				table_id,
				ColumnToCreate {
					fragment: Some(column.fragment.clone()),
					namespace_name: namespace_name.to_string(),
					object_name: pre.name.clone(),
					column: column.name.text().to_string(),
					constraint: column.constraint,
					properties: column.properties,
					index,
					auto_increment: column.auto_increment,
					dictionary_id: column.dictionary_id,
				},
			)?;
			Ok(())
		})?;
		self.get_or_create_table_shape(&mut Transaction::Admin(&mut *txn), &post)?;
		Ok(post)
	}

	#[instrument(name = "catalog::table::drop_column", level = "info", skip(self, txn))]
	pub fn drop_table_column(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		column_name: &str,
		namespace_name: &str,
	) -> Result<Table, ValueError> {
		alter_table_with_tracking(txn, table_id, |txn, pre| {
			let column = find_column_or_error(pre, column_name, namespace_name)?;
			CatalogStore::drop_column(txn, ObjectId::Table(table_id), column.id)?;
			Ok(())
		})
	}

	#[instrument(name = "catalog::table::rename_column", level = "info", skip(self, txn))]
	pub fn rename_table_column(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		old_name: &str,
		new_name: &str,
		namespace_name: &str,
	) -> Result<Table, ValueError> {
		let post = alter_table_with_tracking(txn, table_id, |txn, pre| {
			let column = find_column_or_error(pre, old_name, namespace_name)?;
			if pre.columns.iter().any(|existing| existing.name == new_name) {
				return Err(CatalogError::ColumnAlreadyExists {
					kind: CatalogObjectKind::Table,
					namespace: namespace_name.to_string(),
					name: pre.name.clone(),
					column: new_name.to_string(),
					fragment: Fragment::None,
				}
				.into());
			}
			CatalogStore::rename_column(txn, ObjectId::Table(table_id), column.id, new_name)?;
			Ok(())
		})?;
		self.get_or_create_table_shape(&mut Transaction::Admin(&mut *txn), &post)?;
		Ok(post)
	}
}

#[inline]
fn alter_table_with_tracking<F>(txn: &mut AdminTransaction, table_id: TableId, mutate: F) -> Result<Table, ValueError>
where
	F: FnOnce(&mut AdminTransaction, &Table) -> Result<(), ValueError>,
{
	let pre = CatalogStore::get_table(&mut Transaction::Admin(&mut *txn), table_id)?;
	mutate(txn, &pre)?;
	let post = CatalogStore::get_table(&mut Transaction::Admin(&mut *txn), table_id)?;
	txn.track_table_updated(pre, post.clone())?;
	Ok(post)
}

#[inline]
fn find_column_or_error<'a>(
	table: &'a Table,
	column_name: &str,
	namespace_name: &str,
) -> Result<&'a Column, ValueError> {
	table.columns.iter().find(|c| c.name == column_name).ok_or_else(|| {
		CatalogError::ColumnNotFound {
			kind: CatalogObjectKind::Table,
			namespace: namespace_name.to_string(),
			name: table.name.clone(),
			column: column_name.to_string(),
			fragment: Fragment::None,
		}
		.into()
	})
}

#[inline]
fn resolve_pk_column_ids(
	txn: &mut Transaction<'_>,
	table: &Table,
	pk_column_names: &[String],
) -> Result<Vec<ColumnId>, ValueError> {
	let table_columns = CatalogStore::list_columns(txn, table.id)?;
	pk_column_names
		.iter()
		.map(|name| {
			table_columns.iter().find(|c| &c.name == name).map(|c| c.id).ok_or_else(|| {
				error!(internal!("Primary key column '{}' not found in table '{}'", name, table.name))
			})
		})
		.collect()
}

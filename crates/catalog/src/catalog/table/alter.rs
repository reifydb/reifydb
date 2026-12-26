// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackTableChangeOperations, column::Column, id::object::TableId, object::ObjectId, table::Table,
};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};
use tracing::instrument;

use crate::{
	CatalogStore,
	catalog::{Catalog, table::TableColumnToCreate},
	error::{CatalogError, kind::CatalogObjectKind},
	store::{column::create::ColumnToCreate, definition::column_index},
};

impl Catalog {
	#[instrument(name = "catalog::table::add_column", level = "info", skip(self, txn, column))]
	pub fn add_table_column(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		column: TableColumnToCreate,
		namespace_name: &str,
	) -> Result<Table, ValueError> {
		self.alter_table_with_tracking(txn, table_id, |txn, pre| {
			let index = column_index(
				CatalogObjectKind::Table,
				&column.name.with_text(&pre.name),
				pre.columns.len(),
			)?;
			for (position, existing) in pre.columns.iter().enumerate() {
				if usize::from(*existing.index) != position {
					let position = column_index(CatalogObjectKind::Table, &column.name, position)?;
					CatalogStore::move_column(
						txn,
						ObjectId::Table(table_id),
						existing.id,
						position,
					)?;
				}
			}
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
		})
	}

	#[instrument(name = "catalog::table::drop_column", level = "info", skip(self, txn))]
	pub fn drop_table_column(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		column_name: &str,
		namespace_name: &str,
	) -> Result<Table, ValueError> {
		self.alter_table_with_tracking(txn, table_id, |txn, pre| {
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
		self.alter_table_with_tracking(txn, table_id, |txn, pre| {
			let column = find_column_or_error(pre, old_name, namespace_name)?;
			if pre.columns.iter().any(|existing| existing.is_shown_as(new_name)) {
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
			CatalogStore::rename_declared_column(txn, pre, old_name, new_name)?;
			Ok(())
		})
	}

	fn alter_table_with_tracking<F>(
		&self,
		txn: &mut AdminTransaction,
		table_id: TableId,
		mutate: F,
	) -> Result<Table, ValueError>
	where
		F: FnOnce(&mut AdminTransaction, &Table) -> Result<(), ValueError>,
	{
		let pre = CatalogStore::get_table(&mut Transaction::Admin(&mut *txn), table_id)?;
		mutate(txn, &pre)?;
		let altered = CatalogStore::get_table(&mut Transaction::Admin(&mut *txn), table_id)?;
		let shape = self.get_or_create_table_shape(&mut Transaction::Admin(&mut *txn), &altered)?;
		if shape.id() != altered.row_shape {
			CatalogStore::set_table_row_shape(txn, table_id, shape.id())?;
		}
		let post = CatalogStore::get_table(&mut Transaction::Admin(&mut *txn), table_id)?;
		txn.track_table_updated(pre, post.clone())?;
		Ok(post)
	}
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

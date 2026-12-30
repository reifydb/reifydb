// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::column::ColumnInfo;
use reifydb_model::interface::catalog::{
	column::Column,
	id::column::ColumnId,
	object::ObjectId,
	property::{ColumnProperty, ColumnPropertyKind},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{CatalogStore, catalog::CatalogImpl};

impl CatalogImpl {
	#[instrument(name = "catalog::column::find_by_name", level = "trace", skip(self, txn, object, name))]
	pub fn find_column_by_name(
		&self,
		txn: &mut Transaction<'_>,
		object: impl Into<ObjectId>,
		name: &str,
	) -> Result<Option<Column>, ValueError> {
		CatalogStore::find_column_by_name(txn, object, name)
	}

	#[instrument(name = "catalog::column::get", level = "trace", skip(self, txn))]
	pub fn get_column(&self, txn: &mut Transaction<'_>, column_id: ColumnId) -> Result<Column, ValueError> {
		CatalogStore::get_column(txn, column_id)
	}

	#[instrument(name = "catalog::column::list_all", level = "trace", skip(self, txn))]
	pub fn list_columns_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<ColumnInfo>, ValueError> {
		CatalogStore::list_columns_all(txn)
	}

	#[instrument(name = "catalog::column::create_policy", level = "info", skip(self, txn))]
	pub fn create_column_property(
		&self,
		txn: &mut AdminTransaction,
		column: ColumnId,
		policy: ColumnPropertyKind,
	) -> Result<ColumnProperty, ValueError> {
		CatalogStore::create_column_property(txn, column, policy)
	}
}

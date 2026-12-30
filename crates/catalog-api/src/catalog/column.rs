// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	column::Column,
	id::{column::ColumnId, object::NamespaceId},
	object::ObjectId,
	property::{ColumnProperty, ColumnPropertyKind},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::error::kind::CatalogObjectKind;

pub struct ColumnInfo {
	pub column: Column,
	pub ordinal: usize,
	pub object_id: ObjectId,
	pub is_view: bool,
	pub entity_kind: &'static str,
	pub entity_name: String,
	pub namespace: NamespaceId,
}

pub trait ColumnCatalog {
	fn find_column_by_name(
		&self,
		txn: &mut Transaction<'_>,
		object: ObjectId,
		name: &str,
	) -> Result<Option<Column>, ValueError>;

	fn get_column(&self, txn: &mut Transaction<'_>, column_id: ColumnId) -> Result<Column, ValueError>;

	fn list_columns_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<ColumnInfo>, ValueError>;

	fn create_column_property(
		&self,
		txn: &mut AdminTransaction,
		column: ColumnId,
		policy: ColumnPropertyKind,
	) -> Result<ColumnProperty, ValueError>;

	fn reject_too_many_columns(
		&self,
		kind: CatalogObjectKind,
		name: &Fragment,
		count: usize,
	) -> Result<(), ValueError>;
}

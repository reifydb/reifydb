// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	id::{column::ColumnId, index::PrimaryKeyId, object::TableId},
	key::PrimaryKey,
	object::ObjectId,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

#[derive(Debug, Clone)]
pub struct PrimaryKeyToCreate {
	pub object: ObjectId,
	pub column_ids: Vec<ColumnId>,
}

pub trait PrimaryKeyCatalog {
	fn create_primary_key(
		&self,
		txn: &mut AdminTransaction,
		to_create: PrimaryKeyToCreate,
	) -> Result<PrimaryKeyId, ValueError>;

	fn drop_table_primary_key(
		&self,
		txn: &mut AdminTransaction,
		table: TableId,
		primary_key: PrimaryKey,
	) -> Result<(), ValueError>;

	fn find_primary_key(
		&self,
		txn: &mut Transaction<'_>,
		object: ObjectId,
	) -> Result<Option<PrimaryKey>, ValueError>;
}

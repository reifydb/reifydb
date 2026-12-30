// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::primary_key::{PrimaryKeyCatalog, PrimaryKeyToCreate};
use reifydb_model::interface::catalog::{
	id::{index::PrimaryKeyId, object::TableId},
	key::PrimaryKey,
	object::ObjectId,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl PrimaryKeyCatalog for CatalogImpl {
	fn create_primary_key(
		&self,
		txn: &mut AdminTransaction,
		to_create: PrimaryKeyToCreate,
	) -> Result<PrimaryKeyId, ValueError> {
		CatalogImpl::create_primary_key(self, txn, to_create)
	}

	fn drop_table_primary_key(
		&self,
		txn: &mut AdminTransaction,
		table: TableId,
		primary_key: PrimaryKey,
	) -> Result<(), ValueError> {
		CatalogImpl::drop_table_primary_key(self, txn, table, primary_key)
	}

	fn find_primary_key(
		&self,
		txn: &mut Transaction<'_>,
		object: ObjectId,
	) -> Result<Option<PrimaryKey>, ValueError> {
		CatalogImpl::find_primary_key(self, txn, object)
	}
}

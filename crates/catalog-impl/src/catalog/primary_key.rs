// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::primary_key::PrimaryKeyToCreate;
use reifydb_model::interface::catalog::{
	id::{index::PrimaryKeyId, object::TableId},
	key::PrimaryKey,
	object::ObjectId,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;
use tracing::{instrument, warn};

use crate::{
	CatalogStore, catalog::CatalogImpl, store::primary_key::create::PrimaryKeyToCreate as StorePrimaryKeyToCreate,
};

impl From<PrimaryKeyToCreate> for StorePrimaryKeyToCreate {
	fn from(to_create: PrimaryKeyToCreate) -> Self {
		StorePrimaryKeyToCreate {
			object: to_create.object,
			column_ids: to_create.column_ids,
		}
	}
}

impl CatalogImpl {
	#[instrument(name = "catalog::primary_key::create", level = "info", skip(self, txn, to_create))]
	pub fn create_primary_key(
		&self,
		txn: &mut AdminTransaction,
		to_create: PrimaryKeyToCreate,
	) -> Result<PrimaryKeyId, ValueError> {
		CatalogStore::create_primary_key(txn, to_create.into())
	}

	#[instrument(name = "catalog::primary_key::drop", level = "info", skip(self, txn, primary_key))]
	pub fn drop_table_primary_key(
		&self,
		txn: &mut AdminTransaction,
		table: TableId,
		primary_key: PrimaryKey,
	) -> Result<(), ValueError> {
		CatalogStore::drop_table_primary_key(txn, table, primary_key)
	}

	#[instrument(name = "catalog::primary_key::find", level = "trace", skip(self, txn, object))]
	pub fn find_primary_key(
		&self,
		txn: &mut Transaction<'_>,
		object: impl Into<ObjectId>,
	) -> Result<Option<PrimaryKey>, ValueError> {
		let object = object.into();
		let cacheable = !matches!(&*txn, Transaction::Admin(_) | Transaction::Test(_));
		if cacheable
			&& let Some(primary_key_id) = self.cache.find_primary_key_id_by_object(object)
			&& let Some(primary_key) = self.cache.find_primary_key_at(primary_key_id, txn.version())
		{
			return Ok(Some(primary_key));
		}
		if let Some(primary_key) = CatalogStore::find_primary_key(txn, object)? {
			if cacheable {
				warn!("primary key for object {:?} found in storage but not in CatalogCache", object);
			}
			return Ok(Some(primary_key));
		}
		Ok(None)
	}
}

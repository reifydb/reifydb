// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{id::object::TableId, table::Table},
	internal,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_table(rx: &mut Transaction<'_>, table: TableId) -> Result<Table, ValueError> {
		CatalogStore::find_table(rx, table)?.ok_or_else(|| {
			ValueError(Box::new(internal!(
				"Table with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				table
			)))
		})
	}
}

#[cfg(test)]
pub mod tests;

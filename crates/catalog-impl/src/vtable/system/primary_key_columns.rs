// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemPrimaryKeyColumns {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemPrimaryKeyColumns {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemPrimaryKeyColumns {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_primary_key_columns_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemPrimaryKeyColumns {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = CatalogStore::list_primary_key_columns(txn)?
			.into_iter()
			.map(|(pk_id, column_id, ordinal)| {
				vec![Value::uint64(pk_id), Value::uint64(column_id), Value::uint16(ordinal as u16)]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["primary_key_id", "column_id", "ordinal"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

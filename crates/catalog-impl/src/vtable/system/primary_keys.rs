// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemPrimaryKeys {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemPrimaryKeys {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemPrimaryKeys {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_primary_keys_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemPrimaryKeys {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = CatalogStore::list_primary_keys(txn)?
			.into_iter()
			.map(|pk_info| vec![Value::uint64(pk_info.def.id.0), Value::uint64(pk_info.object_id)])
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "object_id"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

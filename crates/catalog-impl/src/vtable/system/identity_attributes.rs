// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemIdentityAttributes {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemIdentityAttributes {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemIdentityAttributes {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_identity_attributes_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemIdentityAttributes {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let attributes = CatalogStore::list_all_identity_attributes(txn)?;

		let rows = attributes
			.into_iter()
			.map(|a| vec![Value::uint64(a.id), Value::utf8(a.name), Value::utf8(a.value_type.to_string())])
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "name", "value_type"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

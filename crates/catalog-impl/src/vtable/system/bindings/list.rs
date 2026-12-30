// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use super::common_vtable_values;
use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemBindings {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemBindings {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemBindings {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_bindings_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemBindings {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let bindings = CatalogStore::list_bindings_all(txn)?;

		let rows = bindings
			.iter()
			.map(|b| {
				let mut row = common_vtable_values(b);
				row.push(Value::utf8(b.format.as_str()));
				row.push(Value::utf8(b.protocol.protocol_str()));
				row
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&["id", "namespace_id", "procedure_id", "name", "format", "kind"],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

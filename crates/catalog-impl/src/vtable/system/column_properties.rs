// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemColumnProperties {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemColumnProperties {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemColumnProperties {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_column_properties_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemColumnProperties {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = CatalogStore::list_column_properties_all(txn)?
			.into_iter()
			.map(|prop| {
				vec![
					Value::uint64(prop.id.0),
					Value::uint64(prop.column.0),
					Value::utf8(prop.property.kind_name()),
					Value::utf8(prop.property.value_name()),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "column_id", "kind", "value"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

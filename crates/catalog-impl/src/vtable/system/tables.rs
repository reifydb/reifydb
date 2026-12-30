// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemTables {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemTables {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemTables {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_tables_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemTables {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let tables = CatalogStore::list_tables(txn)?;

		let rows = tables
			.into_iter()
			.map(|table| {
				vec![
					Value::uint64(table.id.number()),
					Value::uint64(table.namespace.0),
					Value::utf8(table.name.as_str()),
					table.primary_key
						.as_ref()
						.map(|pk| pk.id.0)
						.map(Value::Uint64)
						.unwrap_or(Value::none_of(ValueType::Uint64)),
					Value::utf8(table.time.domain().as_str()),
					table.time.ts().map_or(Value::none(), Value::utf8),
					Value::utf8(table.id.durability().as_str()),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&["id", "namespace_id", "name", "primary_key_id", "time_domain", "time_column", "durability"],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

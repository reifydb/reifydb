// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{catalog::CatalogImpl, system::SystemCatalog, vtable::VTableRegistry};

pub struct SystemTablesVirtual {
	pub(crate) vtable: Arc<VTable>,
	pub(crate) catalog: CatalogImpl,
	exhausted: bool,
}

impl SystemTablesVirtual {
	pub fn new(catalog: CatalogImpl) -> Self {
		Self {
			vtable: SystemCatalog::get_system_virtual_tables_table().clone(),
			catalog,
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemTablesVirtual {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let mut rows = Vec::new();
		for vtable in VTableRegistry::list_vtables(txn)? {
			rows.push(vec![
				Value::uint64(vtable.id.0),
				Value::uint64(vtable.namespace.0),
				Value::utf8(vtable.name.as_str()),
				Value::utf8("system"),
			]);
		}
		for def in self.catalog.list_user_vtables() {
			rows.push(vec![
				Value::uint64(def.id.0),
				Value::uint64(def.namespace.0),
				Value::utf8(def.name.as_str()),
				Value::utf8("user"),
			]);
		}

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "namespace_id", "name", "kind"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

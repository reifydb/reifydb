// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{
	catalog::CatalogImpl,
	system::SystemCatalog,
	vtable::{VTableRegistry, system::type_constraint_text},
};

pub struct SystemVirtualTableColumns {
	pub(crate) vtable: Arc<VTable>,
	pub(crate) catalog: CatalogImpl,
	exhausted: bool,
}

impl SystemVirtualTableColumns {
	pub fn new(catalog: CatalogImpl) -> Self {
		Self {
			vtable: SystemCatalog::get_system_virtual_table_columns_table().clone(),
			catalog,
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemVirtualTableColumns {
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
			for (ordinal, col) in vtable.columns.iter().enumerate() {
				rows.push(vec![
					Value::uint64(col.id.0),
					Value::uint64(vtable.id.0),
					Value::utf8(col.name.as_str()),
					Value::utf8(type_constraint_text(&col.constraint)),
					Value::uint16(ordinal as u16),
				]);
			}
		}
		for vtable in self.catalog.list_user_vtables() {
			for (ordinal, col) in vtable.columns.iter().enumerate() {
				rows.push(vec![
					Value::uint64(col.id.0),
					Value::uint64(vtable.id.0),
					Value::utf8(col.name.as_str()),
					Value::utf8(type_constraint_text(&col.constraint)),
					Value::uint16(ordinal as u16),
				]);
			}
		}

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "vtable_id", "name", "type", "ordinal"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

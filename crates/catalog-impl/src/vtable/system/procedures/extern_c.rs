// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::{procedure::Procedure, vtable::VTable};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{catalog::CatalogImpl, system::SystemCatalog};

pub struct SystemProcedureExternC {
	pub(crate) vtable: Arc<VTable>,
	pub(crate) catalog: CatalogImpl,
	exhausted: bool,
}

impl SystemProcedureExternC {
	pub fn new(catalog: CatalogImpl) -> Self {
		Self {
			vtable: SystemCatalog::get_system_procedures_extern_c_table().clone(),
			catalog,
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemProcedureExternC {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let mut rows = Vec::new();
		for entry in self.catalog.cache.procedures.iter() {
			if let Some(Procedure::ExternC {
				id,
				namespace,
				name,
				handler_name,
				library_path,
				entry_symbol,
				..
			}) = entry.value().get_latest()
			{
				rows.push(vec![
					Value::uint64(*id),
					Value::uint64(namespace.0),
					Value::utf8(name.as_str()),
					Value::utf8(handler_name.as_str()),
					Value::utf8(library_path.to_string_lossy()),
					Value::utf8(entry_symbol.as_str()),
				]);
			}
		}

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&["id", "namespace_id", "name", "handler_name", "library_path", "entry_symbol"],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

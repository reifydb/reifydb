// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::catalog::{procedure::Procedure, vtable::VTable},
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::{
	catalog::Catalog,
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

pub struct SystemProcedureExternWasm {
	pub(crate) vtable: Arc<VTable>,
	pub(crate) catalog: Catalog,
	exhausted: bool,
}

impl SystemProcedureExternWasm {
	pub fn new(catalog: Catalog) -> Self {
		Self {
			vtable: SystemCatalog::get_system_procedures_extern_wasm_table().clone(),
			catalog,
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemProcedureExternWasm {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let mut id_col = ColumnBuilder::with_capacity(ValueType::Uint64, 0);
		let mut ns_col = ColumnBuilder::with_capacity(ValueType::Uint64, 0);
		let mut name_col = ColumnBuilder::with_capacity(ValueType::Utf8, 0);
		let mut handler_col = ColumnBuilder::with_capacity(ValueType::Utf8, 0);
		let mut module_col = ColumnBuilder::with_capacity(ValueType::Uint64, 0);

		for entry in self.catalog.cache.procedures.iter() {
			if let Some(Procedure::ExternWasm {
				id,
				namespace,
				name,
				handler_name,
				module_id,
				..
			}) = entry.value().get_latest()
			{
				id_col.push(*id);
				ns_col.push(namespace.0);
				name_col.push(name.as_str());
				handler_col.push(handler_name.as_str());
				module_col.push(module_id.0);
			}
		}

		let columns = vec![
			id_col.finish("id"),
			ns_col.finish("namespace_id"),
			name_col.finish("name"),
			handler_col.finish("handler_name"),
			module_col.finish("module_id"),
		];

		self.exhausted = true;
		Ok(Some(Batch {
			batch: batch(columns)?,
		}))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

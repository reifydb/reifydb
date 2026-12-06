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

pub struct SystemProcedureExternC {
	pub(crate) vtable: Arc<VTable>,
	pub(crate) catalog: Catalog,
	exhausted: bool,
}

impl SystemProcedureExternC {
	pub fn new(catalog: Catalog) -> Self {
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

		let mut id_col = ColumnBuilder::with_capacity(ValueType::Uint64, 0);
		let mut ns_col = ColumnBuilder::with_capacity(ValueType::Uint64, 0);
		let mut name_col = ColumnBuilder::with_capacity(ValueType::Utf8, 0);
		let mut handler_col = ColumnBuilder::with_capacity(ValueType::Utf8, 0);
		let mut library_col = ColumnBuilder::with_capacity(ValueType::Utf8, 0);
		let mut entry_col = ColumnBuilder::with_capacity(ValueType::Utf8, 0);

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
				id_col.push(*id);
				ns_col.push(namespace.0);
				name_col.push(name.as_str());
				handler_col.push(handler_name.as_str());
				library_col.push(library_path.to_string_lossy().as_ref());
				entry_col.push(entry_symbol.as_str());
			}
		}

		let columns = vec![
			id_col.finish("id"),
			ns_col.finish("namespace_id"),
			name_col.finish("name"),
			handler_col.finish("handler_name"),
			library_col.finish("library_path"),
			entry_col.finish("entry_symbol"),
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

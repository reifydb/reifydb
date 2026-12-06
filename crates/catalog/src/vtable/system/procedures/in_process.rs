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

pub struct SystemProcedureInProcess {
	pub(crate) vtable: Arc<VTable>,
	pub(crate) catalog: Catalog,
	exhausted: bool,
}

impl SystemProcedureInProcess {
	pub fn new(catalog: Catalog) -> Self {
		Self {
			vtable: SystemCatalog::get_system_procedures_in_process_table().clone(),
			catalog,
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemProcedureInProcess {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let mut ids = Vec::new();
		let mut namespace_ids = Vec::new();
		let mut names = Vec::new();
		let mut handler_names = Vec::new();

		for entry in self.catalog.cache.procedures.iter() {
			if let Some(Procedure::InProcess {
				id,
				namespace,
				name,
				handler_name,
				..
			}) = entry.value().get_latest()
			{
				ids.push(*id);
				namespace_ids.push(namespace.0);
				names.push(name.clone());
				handler_names.push(handler_name.clone());
			}
		}

		let len = ids.len();
		let mut id_col = ColumnBuilder::with_capacity(ValueType::Uint64, len);
		let mut ns_col = ColumnBuilder::with_capacity(ValueType::Uint64, len);
		let mut name_col = ColumnBuilder::with_capacity(ValueType::Utf8, len);
		let mut handler_col = ColumnBuilder::with_capacity(ValueType::Utf8, len);

		for v in &ids {
			id_col.push(*v);
		}
		for v in &namespace_ids {
			ns_col.push(*v);
		}
		for v in &names {
			name_col.push(v.as_str());
		}
		for v in &handler_names {
			handler_col.push(v.as_str());
		}

		let columns = vec![
			id_col.finish("id"),
			ns_col.finish("namespace_id"),
			name_col.finish("name"),
			handler_col.finish("handler_name"),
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

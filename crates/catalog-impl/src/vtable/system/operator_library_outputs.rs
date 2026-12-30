// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext, operator_library::OperatorLibrary};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{system::SystemCatalog, vtable::system::type_constraint_text};

pub struct SystemOperatorLibraryOutputs {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
	operator_store: OperatorLibrary,
}

impl SystemOperatorLibraryOutputs {
	pub fn new(operator_store: OperatorLibrary) -> Self {
		Self {
			vtable: SystemCatalog::get_system_operator_library_outputs_table().clone(),
			exhausted: false,
			operator_store,
		}
	}
}

impl BaseVTable for SystemOperatorLibraryOutputs {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let infos = self.operator_store.list();
		let rows = infos
			.iter()
			.flat_map(|info| {
				info.output_columns.iter().enumerate().map(|(ordinal, col)| {
					vec![
						Value::utf8(info.operator.as_str()),
						Value::uint16(ordinal as u16),
						Value::utf8(col.name.as_str()),
						Value::utf8(type_constraint_text(&col.field_type)),
						Value::utf8(col.description.as_str()),
					]
				})
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["operator_name", "ordinal", "name", "type", "description"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

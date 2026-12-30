// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext, operator_library::OperatorLibrary};
use reifydb_model::interface::{catalog::vtable::VTable, flow::OperatorCapability};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::system::SystemCatalog;

pub struct SystemOperatorLibraries {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
	operator_store: OperatorLibrary,
}

impl SystemOperatorLibraries {
	pub fn new(operator_store: OperatorLibrary) -> Self {
		Self {
			vtable: SystemCatalog::get_system_operator_libraries_table().clone(),
			exhausted: false,
			operator_store,
		}
	}
}

impl BaseVTable for SystemOperatorLibraries {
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
			.map(|info| {
				vec![
					Value::utf8(info.operator.as_str()),
					Value::utf8(info.library_path.to_str().unwrap_or("<invalid path>")),
					info.abi.map_or(Value::none(), Value::uint64),
					Value::utf8(info.shim.as_str()),
					Value::bool(info.capabilities & OperatorCapability::Insert.bit() != 0),
					Value::bool(info.capabilities & OperatorCapability::Update.bit() != 0),
					Value::bool(info.capabilities & OperatorCapability::Delete.bit() != 0),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&["operator_name", "library_path", "abi", "shim", "can_insert", "can_update", "can_delete"],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

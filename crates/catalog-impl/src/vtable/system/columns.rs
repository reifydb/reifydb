// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog, vtable::system::type_constraint_text};

pub struct SystemColumnsTable {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemColumnsTable {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemColumnsTable {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_columns_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemColumnsTable {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = CatalogStore::list_columns_all(txn)?
			.into_iter()
			.map(|info| {
				let column_type = type_constraint_text(&info.column.constraint);
				vec![
					Value::uint64(info.column.id.0),
					Value::uint64(info.object_id.as_u64()),
					Value::utf8(info.object_id.kind_name()),
					Value::utf8(info.column.name),
					Value::utf8(column_type),
					Value::uint16(info.ordinal as u16),
					Value::bool(info.column.auto_increment),
					info.column.dictionary_id.map_or(Value::none(), |d| Value::uint64(d.0)),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&[
				"id",
				"object_id",
				"object_kind",
				"name",
				"type",
				"ordinal",
				"auto_increment",
				"dictionary_id",
			],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

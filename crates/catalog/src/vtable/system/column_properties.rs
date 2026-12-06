// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::catalog::vtable::VTable,
	value::{batch::batch, column::factory},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

pub struct SystemColumnProperties {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemColumnProperties {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemColumnProperties {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_column_properties_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemColumnProperties {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let mut property_ids = Vec::new();
		let mut column_ids = Vec::new();
		let mut property_types = Vec::new();
		let mut property_values = Vec::new();

		let properties = CatalogStore::list_column_properties_all(txn)?;
		for prop in properties {
			property_ids.push(prop.id.0);
			column_ids.push(prop.column.0);
			property_types.push(prop.property.kind_name());
			property_values.push(prop.property.value_name());
		}

		let columns = vec![
			factory::uint64("id", property_ids),
			factory::uint64("column_id", column_ids),
			factory::utf8("kind", property_types),
			factory::utf8("value", property_values),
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

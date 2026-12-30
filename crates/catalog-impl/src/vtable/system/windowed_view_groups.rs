// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemWindowedViewGroups {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemWindowedViewGroups {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemWindowedViewGroups {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_windowed_view_groups_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemWindowedViewGroups {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let groups = CatalogStore::list_windowed_view_groups_all(txn)?;
		let rows = groups
			.into_iter()
			.map(|group| {
				vec![
					Value::uint64(group.id.0),
					Value::uint64(group.namespace.0),
					Value::utf8(group.name),
					Value::uint64(group.flow.0),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "namespace_id", "name", "flow_id"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemDictionaries {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemDictionaries {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemDictionaries {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_dictionaries_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemDictionaries {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = CatalogStore::list_all_dictionaries(txn)?
			.into_iter()
			.map(|dict| {
				vec![
					Value::uint64(dict.id.0),
					Value::uint64(dict.namespace.0),
					Value::utf8(dict.name),
					Value::utf8(dict.value_type.to_string()),
					Value::utf8(dict.id_type.to_string()),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "namespace_id", "name", "value_type", "id_type"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

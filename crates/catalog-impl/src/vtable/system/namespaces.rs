// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemNamespaces {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemNamespaces {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemNamespaces {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_namespaces_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemNamespaces {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = CatalogStore::list_namespaces_all(txn)?
			.into_iter()
			.map(|namespace| {
				vec![
					Value::uint64(namespace.id().0),
					Value::utf8(namespace.name()),
					Value::utf8(namespace.local_name()),
					Value::uint64(namespace.parent_id().0),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "name", "local_name", "parent_id"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemIdentities {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemIdentities {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemIdentities {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_identities_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemIdentities {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let identities = CatalogStore::list_all_identities(txn)?;

		let rows = identities
			.into_iter()
			.map(|u| {
				let kind = u.resolved_kind().as_str().to_string();
				vec![
					Value::IdentityId(u.id),
					Value::utf8(u.name),
					Value::bool(u.enabled),
					Value::utf8(kind),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "name", "enabled", "kind"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

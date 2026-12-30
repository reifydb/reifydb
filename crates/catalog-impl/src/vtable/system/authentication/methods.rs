// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::{
	error::CatalogError,
	vtable::{BaseVTable, Batch, VTableContext},
};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};
use serde_json::to_string;

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemAuthenticationMethods {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemAuthenticationMethods {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemAuthenticationMethods {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_authentication_methods_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemAuthenticationMethods {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let methods = CatalogStore::list_all_authentication_methods(txn)?;

		let mut rows = Vec::new();
		for m in methods {
			let json =
				to_string(&m.properties).map_err(|e| CatalogError::AuthenticationMethodProperties {
					method: m.name.clone(),
					reason: e.to_string(),
				})?;
			rows.push(vec![
				Value::uint64(m.id),
				Value::utf8(m.name),
				m.ttl.map_or(Value::none(), Value::Duration),
				Value::bool(m.promote_guest),
				Value::utf8(json),
			]);
		}

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "name", "ttl", "promote_guest", "properties"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemAuthenticationCredentials {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemAuthenticationCredentials {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemAuthenticationCredentials {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_authentication_credentials_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemAuthenticationCredentials {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let auths = CatalogStore::list_all_authentications(txn)?;

		let rows = auths
			.into_iter()
			.map(|a| vec![Value::uint64(a.id), Value::IdentityId(a.identity), Value::utf8(a.method)])
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "identity_id", "method"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

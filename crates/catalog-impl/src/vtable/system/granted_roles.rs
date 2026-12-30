// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemGrantedRoles {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemGrantedRoles {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemGrantedRoles {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_granted_roles_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemGrantedRoles {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let granted_roles = CatalogStore::list_all_granted_roles(txn)?;

		let rows = granted_roles
			.into_iter()
			.map(|ir| vec![Value::IdentityId(ir.identity), Value::uint64(ir.role_id)])
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["identity_id", "role_id"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

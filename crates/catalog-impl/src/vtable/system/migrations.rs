// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::{migration::MigrationAction, vtable::VTable};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemMigrations {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemMigrations {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemMigrations {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_migrations_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemMigrations {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let defs = CatalogStore::list_migrations(txn)?;
		let events = CatalogStore::list_migration_events(txn)?;

		let rows = defs
			.iter()
			.map(|def| {
				let action = match events.iter().find(|e| e.migration_id == def.id) {
					Some(e) => match e.action {
						MigrationAction::Applied => "Applied",
						MigrationAction::Rollback => "Rollback",
					},
					None => "Pending",
				};
				vec![
					Value::utf8(def.name.as_str()),
					Value::utf8(action),
					Value::utf8(def.body.as_str()),
					def.rollback_body.as_deref().map_or(Value::none(), Value::utf8),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["name", "action", "body", "rollback_body"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

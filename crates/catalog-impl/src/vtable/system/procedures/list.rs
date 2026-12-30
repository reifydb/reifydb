// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::{procedure::Procedure, vtable::VTable};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, catalog::CatalogImpl, system::SystemCatalog};

pub struct SystemProcedures {
	pub(crate) vtable: Arc<VTable>,
	pub(crate) catalog: CatalogImpl,
	exhausted: bool,
}

impl SystemProcedures {
	pub fn new(catalog: CatalogImpl) -> Self {
		Self {
			vtable: SystemCatalog::get_system_procedures_table().clone(),
			catalog,
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemProcedures {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let mut procs: Vec<Procedure> =
			CatalogStore::list_procedures_all(txn)?.into_iter().filter(Procedure::is_persistent).collect();
		procs.extend(self
			.catalog
			.cache
			.procedures
			.iter()
			.filter_map(|entry| entry.value().get_latest())
			.filter(|p| !p.is_persistent()));

		let rows = procs
			.iter()
			.map(|p| {
				vec![
					Value::uint64(*p.id()),
					Value::uint64(p.namespace().0),
					Value::utf8(p.name()),
					Value::utf8(p.kind().as_str()),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "namespace_id", "name", "kind"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

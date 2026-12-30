// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::{sumtype::SumTypeKind, vtable::VTable};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemEvents {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemEvents {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemEvents {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_events_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemEvents {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let sumtypes: Vec<_> = CatalogStore::list_all_sumtypes(txn)?
			.into_iter()
			.filter(|st| st.kind == SumTypeKind::Event)
			.collect();

		let rows = sumtypes
			.into_iter()
			.map(|st| vec![Value::uint64(st.id.0), Value::uint64(st.namespace.0), Value::utf8(st.name)])
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "namespace_id", "name"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

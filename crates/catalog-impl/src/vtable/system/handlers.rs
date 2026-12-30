// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::{procedure::Procedure, vtable::VTable};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{catalog::CatalogImpl, system::SystemCatalog};

pub struct SystemHandlers {
	pub(crate) vtable: Arc<VTable>,
	pub(crate) catalog: CatalogImpl,
	exhausted: bool,
}

impl SystemHandlers {
	pub fn new(catalog: CatalogImpl) -> Self {
		Self {
			vtable: SystemCatalog::get_system_handlers_table().clone(),
			catalog,
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemHandlers {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let mut ids = Vec::new();
		let mut namespace_ids = Vec::new();
		let mut names = Vec::new();
		let mut sumtype_ids = Vec::new();
		let mut variant_tags = Vec::new();

		let mut collect = |proc_def: &Procedure| {
			if let Some(variant) = proc_def.event_variant()
				&& !ids.contains(&*proc_def.id())
			{
				ids.push(*proc_def.id());
				namespace_ids.push(proc_def.namespace().0);
				names.push(proc_def.name().to_string());
				sumtype_ids.push(variant.sumtype_id.0);
				variant_tags.push(variant.variant_tag);
			}
		};

		for entry in self.catalog.cache.procedures.iter() {
			if let Some(ref proc_def) = entry.value().get_latest() {
				collect(proc_def);
			}
		}

		if let Transaction::Test(t) = txn {
			for change in &t.inner.changes.procedure {
				if let Some(proc_def) = &change.post {
					collect(proc_def);
				}
			}
		}

		let rows = (0..ids.len())
			.map(|i| {
				vec![
					Value::uint64(ids[i]),
					Value::uint64(namespace_ids[i]),
					Value::utf8(names[i].as_str()),
					Value::uint64(sumtype_ids[i]),
					Value::uint8(variant_tags[i]),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "namespace_id", "name", "sumtype_id", "variant_tag"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

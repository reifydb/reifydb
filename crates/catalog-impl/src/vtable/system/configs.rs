// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_core::util::ioc::IocContainer;
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{cache::CatalogCache, system::SystemCatalog};

pub struct SystemConfigs {
	pub(crate) vtable: Arc<VTable>,
	ioc: IocContainer,
	exhausted: bool,
}

impl SystemConfigs {
	pub fn new(ioc: IocContainer) -> Self {
		Self {
			vtable: SystemCatalog::get_configs_table().clone(),
			ioc,
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemConfigs {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let version = txn.version();
		let mut configs = match self.ioc.try_resolve::<CatalogCache>() {
			Some(catalog) => catalog.list_configs_at(version),
			None => vec![],
		};

		if let Transaction::Test(t) = txn {
			for change in &t.inner.changes.config {
				if let Some(post) = &change.post
					&& let Some(cfg) = configs.iter_mut().find(|c| c.key == post.key)
				{
					cfg.value = post.value.clone();
				}
			}
		}

		let rows = configs
			.iter()
			.map(|cfg| {
				vec![
					Value::utf8(cfg.key.to_string()),
					Value::utf8(cfg.value.as_string()),
					Value::utf8(cfg.value_default.as_string()),
					Value::utf8(cfg.description),
					Value::bool(cfg.requires_restart),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&["key", "value", "default_value", "description", "requires_restart"],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

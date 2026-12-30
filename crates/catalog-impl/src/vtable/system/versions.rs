// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_core::util::ioc::IocContainer;
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::system::SystemCatalog;

pub struct SystemVersions {
	pub(crate) vtable: Arc<VTable>,
	ioc: IocContainer,
	exhausted: bool,
}

impl SystemVersions {
	pub fn new(ioc: IocContainer) -> Self {
		Self {
			vtable: SystemCatalog::get_system_versions_table().clone(),
			ioc,
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemVersions {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, _txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let versions = match self.ioc.try_resolve::<SystemCatalog>() {
			Some(catalog) => catalog.get_system_versions().to_vec(),
			None => vec![],
		};

		let rows = versions
			.into_iter()
			.map(|version| {
				vec![
					Value::utf8(version.name.as_str()),
					Value::utf8(version.version.as_str()),
					Value::utf8(version.description.as_str()),
					Value::utf8(version.r#type.to_string()),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["name", "version", "description", "kind"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

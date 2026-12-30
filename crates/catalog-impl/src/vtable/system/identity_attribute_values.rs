// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::{identity::IdentityAttributeId, vtable::VTable};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemIdentityAttributeValues {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemIdentityAttributeValues {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemIdentityAttributeValues {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_identity_attribute_values_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemIdentityAttributeValues {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let attribute_names: HashMap<IdentityAttributeId, String> =
			CatalogStore::list_all_identity_attributes(txn)?.into_iter().map(|a| (a.id, a.name)).collect();

		let values = CatalogStore::list_all_identity_attribute_values(txn)?;
		let mut rows: Vec<_> = values
			.into_iter()
			.map(|v| (attribute_names.get(&v.attribute).cloned().unwrap_or_default(), v))
			.collect();
		rows.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.value.cmp(&b.1.value)));

		let rows = rows
			.into_iter()
			.map(|(name, v)| {
				vec![
					Value::IdentityId(v.identity),
					Value::uint64(v.attribute),
					Value::utf8(name),
					Value::Any(Box::new(v.value)),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["identity_id", "attribute_id", "attribute", "value"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_core::{
	interface::catalog::{identity::IdentityAttributeId, vtable::VTable},
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::{
	CatalogStore,
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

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

		let mut identities = ColumnBuilder::with_capacity(ValueType::IdentityId, rows.len());
		let mut attribute_ids = ColumnBuilder::with_capacity(ValueType::Uint64, rows.len());
		let mut attributes = ColumnBuilder::with_capacity(ValueType::Utf8, rows.len());
		let mut values = ColumnBuilder::with_capacity(ValueType::Any, rows.len());

		for (name, v) in rows {
			identities.push(v.identity);
			attribute_ids.push(v.attribute);
			attributes.push(name);
			values.push_value(Value::Any(Box::new(v.value)));
		}

		let columns = vec![
			identities.finish("identity_id"),
			attribute_ids.finish("attribute_id"),
			attributes.finish("attribute"),
			values.finish("value"),
		];

		self.exhausted = true;
		Ok(Some(Batch {
			batch: batch(columns)?,
		}))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

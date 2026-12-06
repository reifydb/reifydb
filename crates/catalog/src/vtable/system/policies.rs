// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::catalog::vtable::VTable,
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::{
	CatalogStore,
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

pub struct SystemPolicies {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemPolicies {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemPolicies {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_policies_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemPolicies {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let policies = CatalogStore::list_all_policies(txn)?;

		let mut ids = ColumnBuilder::with_capacity(ValueType::Uint64, policies.len());
		let mut names = ColumnBuilder::with_capacity(ValueType::Utf8, policies.len());
		let mut target_types = ColumnBuilder::with_capacity(ValueType::Utf8, policies.len());
		let mut target_namespaces = ColumnBuilder::with_capacity(ValueType::Utf8, policies.len());
		let mut target_objects = ColumnBuilder::with_capacity(ValueType::Utf8, policies.len());
		let mut enabled_flags = ColumnBuilder::with_capacity(ValueType::Boolean, policies.len());

		for p in policies {
			ids.push(p.id);
			match p.name.as_deref() {
				Some(value) => names.push(value),
				None => names.push_none(),
			}
			target_types.push(p.target_type.as_str());
			match p.target_namespace.as_deref() {
				Some(value) => target_namespaces.push(value),
				None => target_namespaces.push_none(),
			}
			match p.target_object.as_deref() {
				Some(value) => target_objects.push(value),
				None => target_objects.push_none(),
			}
			enabled_flags.push(p.enabled);
		}

		let columns = vec![
			ids.finish("id"),
			names.finish("name"),
			target_types.finish("target_type"),
			target_namespaces.finish("target_namespace"),
			target_objects.finish("target_object"),
			enabled_flags.finish("enabled"),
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

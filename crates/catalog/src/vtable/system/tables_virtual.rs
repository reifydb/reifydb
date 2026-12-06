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
	catalog::Catalog,
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext, VTableRegistry},
};

pub struct SystemTablesVirtual {
	pub(crate) vtable: Arc<VTable>,
	pub(crate) catalog: Catalog,
	exhausted: bool,
}

impl SystemTablesVirtual {
	pub fn new(catalog: Catalog) -> Self {
		Self {
			vtable: SystemCatalog::get_system_virtual_tables_table().clone(),
			catalog,
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemTablesVirtual {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let mut ids = Vec::new();
		let mut namespaces = Vec::new();
		let mut names = Vec::new();
		let mut kinds = Vec::new();

		for vtable in VTableRegistry::list_vtables(txn)? {
			ids.push(vtable.id.0);
			namespaces.push(vtable.namespace.0);
			names.push(vtable.name.clone());
			kinds.push("system".to_string());
		}

		for def in self.catalog.list_user_vtables() {
			ids.push(def.id.0);
			namespaces.push(def.namespace.0);
			names.push(def.name.clone());
			kinds.push("user".to_string());
		}

		let mut id_col = ColumnBuilder::with_capacity(ValueType::Uint64, ids.len());
		let mut ns_col = ColumnBuilder::with_capacity(ValueType::Uint64, namespaces.len());
		let mut name_col = ColumnBuilder::with_capacity(ValueType::Utf8, names.len());
		let mut kind_col = ColumnBuilder::with_capacity(ValueType::Utf8, kinds.len());

		for id in ids {
			id_col.push(id);
		}
		for ns in namespaces {
			ns_col.push(ns);
		}
		for name in &names {
			name_col.push(name.as_str());
		}
		for kind in &kinds {
			kind_col.push(kind.as_str());
		}

		let columns = vec![
			id_col.finish("id"),
			ns_col.finish("namespace_id"),
			name_col.finish("name"),
			kind_col.finish("kind"),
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

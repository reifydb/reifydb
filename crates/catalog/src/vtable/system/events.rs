// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::catalog::{sumtype::SumTypeKind, vtable::VTable},
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::{
	CatalogStore,
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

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

		let mut ids = ColumnBuilder::with_capacity(ValueType::Uint64, sumtypes.len());
		let mut namespaces = ColumnBuilder::with_capacity(ValueType::Uint64, sumtypes.len());
		let mut names = ColumnBuilder::with_capacity(ValueType::Utf8, sumtypes.len());

		for st in sumtypes {
			ids.push(st.id.0);
			namespaces.push(st.namespace.0);
			names.push(st.name.as_str());
		}

		let columns = vec![ids.finish("id"), namespaces.finish("namespace_id"), names.finish("name")];

		self.exhausted = true;
		Ok(Some(Batch {
			batch: batch(columns)?,
		}))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

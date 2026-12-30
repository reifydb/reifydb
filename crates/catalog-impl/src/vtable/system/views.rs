// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::{
	view::{View, ViewKind},
	vtable::VTable,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemViews {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemViews {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemViews {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_views_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemViews {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let views = CatalogStore::list_views_all(txn)?;

		let rows = views
			.into_iter()
			.map(|view| {
				let kind = match view.kind() {
					ViewKind::Deferred => "deferred",
					ViewKind::Transactional => "transactional",
				};
				let storage = match &view {
					View::Table(_) => "table",
					View::RingBuffer(_) => "ringbuffer",
					View::Series(_) => "series",
					View::Queue(_) => "queue",
				};
				vec![
					Value::uint64(view.id().0),
					Value::uint64(view.namespace().0),
					Value::utf8(view.name()),
					Value::utf8(kind),
					Value::utf8(storage),
					view.primary_key()
						.map(|pk| pk.id.0)
						.map(Value::Uint64)
						.unwrap_or(Value::none_of(ValueType::Uint64)),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&["id", "namespace_id", "name", "kind", "storage_kind", "primary_key_id"],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

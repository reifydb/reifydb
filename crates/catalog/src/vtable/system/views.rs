// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::catalog::{
		view::{View, ViewKind},
		vtable::VTable,
	},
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

		let mut ids = ColumnBuilder::with_capacity(ValueType::Uint64, views.len());
		let mut namespaces = ColumnBuilder::with_capacity(ValueType::Uint64, views.len());
		let mut names = ColumnBuilder::with_capacity(ValueType::Utf8, views.len());
		let mut kinds = ColumnBuilder::with_capacity(ValueType::Utf8, views.len());
		let mut storages = ColumnBuilder::with_capacity(ValueType::Utf8, views.len());
		let mut primary_keys = ColumnBuilder::with_capacity(ValueType::Uint64, views.len());

		for view in views {
			ids.push(view.id().0);
			namespaces.push(view.namespace().0);
			names.push(view.name());
			kinds.push(match view.kind() {
				ViewKind::Deferred => "deferred",
				ViewKind::Transactional => "transactional",
			});
			storages.push(match &view {
				View::Table(_) => "table",
				View::RingBuffer(_) => "ringbuffer",
				View::Series(_) => "series",
				View::Queue(_) => "queue",
			});
			primary_keys.push_value(
				view.primary_key()
					.map(|pk| pk.id.0)
					.map(Value::Uint64)
					.unwrap_or(Value::none_of(ValueType::Uint64)),
			);
		}

		let columns = vec![
			ids.finish("id"),
			namespaces.finish("namespace_id"),
			names.finish("name"),
			kinds.finish("kind"),
			storages.finish("storage_kind"),
			primary_keys.finish("primary_key_id"),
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

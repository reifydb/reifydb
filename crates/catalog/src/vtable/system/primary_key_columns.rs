// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::catalog::vtable::VTable,
	value::{batch::batch, column::factory},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

pub struct SystemPrimaryKeyColumns {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemPrimaryKeyColumns {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemPrimaryKeyColumns {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_primary_key_columns_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemPrimaryKeyColumns {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let mut pk_ids = Vec::new();
		let mut column_ids = Vec::new();
		let mut ordinals = Vec::new();

		let pk_columns = CatalogStore::list_primary_key_columns(txn)?;
		for (pk_id, column_id, ordinal) in pk_columns {
			pk_ids.push(pk_id);
			column_ids.push(column_id);
			ordinals.push(ordinal as u16);
		}

		let columns = vec![
			factory::uint64("primary_key_id", pk_ids),
			factory::uint64("column_id", column_ids),
			factory::uint16("ordinal", ordinals),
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

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, reifydb_assertions, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemSequences {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemSequences {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemSequences {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_sequences_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemSequences {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let rows = CatalogStore::list_sequences(txn)?
			.into_iter()
			.map(|sequence| {
				reifydb_assertions! {
					assert_eq!(sequence.namespace, 1);
				}
				vec![
					Value::uint64(sequence.id.0),
					Value::uint64(sequence.namespace.0),
					Value::utf8(sequence.name),
					Value::uint64(sequence.value),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "namespace_id", "name", "value"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

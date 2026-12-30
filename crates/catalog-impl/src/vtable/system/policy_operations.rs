// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemPolicyOperations {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemPolicyOperations {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemPolicyOperations {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_policy_operations_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemPolicyOperations {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let ops = CatalogStore::list_all_policy_operations(txn)?;

		let rows = ops
			.into_iter()
			.map(|op| {
				vec![
					Value::uint64(op.policy_id),
					Value::utf8(op.operation),
					Value::utf8(op.body_source),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["policy_id", "operation", "body_source"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

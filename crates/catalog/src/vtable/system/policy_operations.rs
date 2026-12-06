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

		let mut policy_ids = ColumnBuilder::with_capacity(ValueType::Uint64, ops.len());
		let mut operations = ColumnBuilder::with_capacity(ValueType::Utf8, ops.len());
		let mut body_sources = ColumnBuilder::with_capacity(ValueType::Utf8, ops.len());

		for op in ops {
			policy_ids.push(op.policy_id);
			operations.push(op.operation.as_str());
			body_sources.push(op.body_source.as_str());
		}

		let columns = vec![
			policy_ids.finish("policy_id"),
			operations.finish("operation"),
			body_sources.finish("body_source"),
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

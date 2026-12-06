// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	interface::catalog::{flow::FlowStatus, vtable::VTable},
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::{
	CatalogStore,
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

pub struct SystemFlowFlows {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemFlowFlows {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemFlowFlows {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_flows_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemFlowFlows {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let flows = CatalogStore::list_flows_all(txn)?;

		let mut ids = ColumnBuilder::with_capacity(ValueType::Uint64, flows.len());
		let mut namespaces = ColumnBuilder::with_capacity(ValueType::Uint64, flows.len());
		let mut names = ColumnBuilder::with_capacity(ValueType::Utf8, flows.len());
		let mut statuses = ColumnBuilder::with_capacity(ValueType::Utf8, flows.len());
		let mut reasons = ColumnBuilder::with_capacity(ValueType::Utf8, flows.len());

		for flow in flows {
			ids.push(flow.id.0);
			namespaces.push(flow.namespace.0);
			names.push(flow.name.as_str());

			let status_str = match flow.status {
				FlowStatus::Active => "Active",
				FlowStatus::Poisoned {
					..
				} => "Poisoned",
			};
			statuses.push(status_str);
			match flow.status.reason() {
				Some(reason) => reasons.push(reason),
				None => reasons.push_none(),
			}
		}

		let columns = vec![
			ids.finish("id"),
			namespaces.finish("namespace_id"),
			names.finish("name"),
			statuses.finish("status"),
			reasons.finish("reason"),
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

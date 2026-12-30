// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::{flow::FlowStatus, vtable::VTable};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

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

		let rows = flows
			.into_iter()
			.map(|flow| {
				let status = match flow.status {
					FlowStatus::Active => "Active",
					FlowStatus::Poisoned {
						..
					} => "Poisoned",
				};
				let reason = flow.status.reason().map_or(Value::none(), Value::utf8);
				vec![
					Value::uint64(flow.id.0),
					Value::uint64(flow.namespace.0),
					Value::utf8(flow.name),
					Value::utf8(status),
					reason,
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "namespace_id", "name", "status", "reason"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

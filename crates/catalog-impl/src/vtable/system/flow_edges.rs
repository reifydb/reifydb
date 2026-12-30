// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::vtable::VTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemFlowEdges {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemFlowEdges {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemFlowEdges {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_flow_edges_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemFlowEdges {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let edges = CatalogStore::list_flow_edges_all(txn)?;

		let rows = edges
			.into_iter()
			.map(|edge| {
				vec![
					Value::uint64(edge.id.0),
					Value::uint64(edge.flow.0),
					Value::uint64(edge.source.0),
					Value::uint64(edge.target.0),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(&self.vtable, &["id", "flow_id", "source_id", "target_id"], rows)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}

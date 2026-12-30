// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	flow::dag::FlowDag,
	interface::catalog::flow::{FlowEdge, FlowId},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub fn load_flow_dag(txn: &mut Transaction<'_>, flow_id: FlowId) -> Result<FlowDag, ValueError> {
		Self::ensure_flow_exist(txn, flow_id)?;
		let node_defs = CatalogStore::list_operators_by_flow(txn, flow_id)?;
		let edge_defs = CatalogStore::list_flow_edges_by_flow(txn, flow_id)?;

		let mut builder = FlowDag::builder(flow_id);

		for node in node_defs {
			builder.add_node(node);
		}

		for edge_def in edge_defs {
			let edge = FlowEdge::new(edge_def.id, flow_id, edge_def.source, edge_def.target);
			builder.add_edge(edge)?;
		}

		let flow = builder.build();
		Ok(flow)
	}

	fn ensure_flow_exist(txn: &mut Transaction<'_>, flow_id: FlowId) -> Result<(), ValueError> {
		CatalogStore::get_flow(txn, flow_id)?;
		Ok(())
	}
}

#[cfg(test)]
mod tests;

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::flow::{FlowEdge, FlowEdgeId, FlowId, OperatorId},
	key::{
		any::TaggedKey,
		flow::{FlowEdgeByFlowKey, FlowEdgeKey},
	},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::flow_edge::shape::{flow_edge, flow_edge_by_flow},
};

impl CatalogStore {
	pub fn list_flow_edges_by_flow(rx: &mut Transaction<'_>, flow_id: FlowId) -> Result<Vec<FlowEdge>, ValueError> {
		let mut edge_ids = Vec::new();
		{
			let stream = rx.range(FlowEdgeByFlowKey::full_scan(flow_id), RangeScope::All, 1024)?;
			for entry in stream {
				let multi = entry?;
				edge_ids.push(FlowEdgeId(flow_edge_by_flow::get_id(EncodedCatalogRow::view(
					&multi.bytes,
				))));
			}
		}

		let mut edges = Vec::new();
		for edge_id in edge_ids {
			if let Some(edge) = Self::find_flow_edge(rx, edge_id)? {
				edges.push(edge);
			}
		}

		edges.sort_by_key(|e| e.id);

		Ok(edges)
	}

	pub(crate) fn list_flow_edges_all(rx: &mut Transaction<'_>) -> Result<Vec<FlowEdge>, ValueError> {
		let mut result = Vec::new();

		let stream = rx.range(FlowEdgeKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let entry = entry?;
			if let TaggedKey::FlowEdge(flow_edge_key) = &entry.key {
				let edge_id = flow_edge_key.edge;
				let flow_id = FlowId(flow_edge::get_flow(EncodedCatalogRow::view(&entry.bytes)));
				let source = OperatorId(flow_edge::get_source(EncodedCatalogRow::view(&entry.bytes)));
				let target = OperatorId(flow_edge::get_target(EncodedCatalogRow::view(&entry.bytes)));

				let edge_def = FlowEdge {
					id: edge_id,
					flow: flow_id,
					source,
					target,
				};

				result.push(edge_def);
			}
		}

		Ok(result)
	}
}

#[cfg(test)]
pub mod tests;

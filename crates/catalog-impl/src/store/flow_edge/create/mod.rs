// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::flow::FlowEdge,
	key::flow::{FlowEdgeByFlowKey, FlowEdgeKey},
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::flow_edge::shape::{flow_edge, flow_edge_by_flow},
};

impl CatalogStore {
	pub(crate) fn create_flow_edge(txn: &mut AdminTransaction, edge_def: &FlowEdge) -> Result<(), ValueError> {
		let mut row = flow_edge::allocate();
		flow_edge::set_id(&mut row, u64::from(edge_def.id));
		flow_edge::set_flow(&mut row, u64::from(edge_def.flow));
		flow_edge::set_source(&mut row, u64::from(edge_def.source));
		flow_edge::set_target(&mut row, u64::from(edge_def.target));

		txn.set(vec![(FlowEdgeKey::new(edge_def.id).into(), row.freeze().into())])?;

		let mut index_row = flow_edge_by_flow::allocate();
		flow_edge_by_flow::set_flow(&mut index_row, u64::from(edge_def.flow));
		flow_edge_by_flow::set_id(&mut index_row, u64::from(edge_def.id));

		txn.set(vec![(FlowEdgeByFlowKey::new(edge_def.flow, edge_def.id).into(), index_row.freeze().into())])?;

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;

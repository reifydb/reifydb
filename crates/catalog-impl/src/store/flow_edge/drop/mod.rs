// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::flow::FlowEdgeId,
	key::flow::{FlowEdgeByFlowKey, FlowEdgeKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_flow_edge(txn: &mut AdminTransaction, edge_id: FlowEdgeId) -> Result<(), ValueError> {
		let edge = CatalogStore::find_flow_edge(&mut Transaction::Admin(&mut *txn), edge_id)?;

		if let Some(edge_def) = edge {
			txn.remove(vec![(FlowEdgeKey::new(edge_id).into(), None)])?;

			txn.remove(vec![(FlowEdgeByFlowKey::new(edge_def.flow, edge_id).into(), None)])?;
		}

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;

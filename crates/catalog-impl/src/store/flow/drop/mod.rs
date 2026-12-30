// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::flow::FlowId,
	key::{
		flow::{FlowKey, FlowVersionKey},
		namespace::NamespaceFlowKey,
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_flow(txn: &mut AdminTransaction, flow_id: FlowId) -> Result<(), ValueError> {
		let flow = CatalogStore::find_flow(&mut Transaction::Admin(&mut *txn), flow_id)?;

		if let Some(flow) = flow {
			let operators =
				CatalogStore::list_operators_by_flow(&mut Transaction::Admin(&mut *txn), flow_id)?;
			for operator in operators {
				CatalogStore::drop_operator(txn, operator.id)?;
			}

			let edges = CatalogStore::list_flow_edges_by_flow(&mut Transaction::Admin(&mut *txn), flow_id)?;
			for edge in edges {
				CatalogStore::drop_flow_edge(txn, edge.id)?;
			}

			txn.remove(vec![(FlowVersionKey::new(flow_id).into(), None)])?;

			txn.remove(vec![(NamespaceFlowKey::new(flow.namespace, flow_id).into(), None)])?;

			txn.remove(vec![(FlowKey::new(flow_id).into(), None)])?;
		}

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;

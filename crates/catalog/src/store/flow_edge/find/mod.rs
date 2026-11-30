// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::flow::{FlowEdge, FlowEdgeId, FlowId, OperatorId},
	key::flow::FlowEdgeKey,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::flow_edge::shape::flow_edge};

impl CatalogStore {
	pub(crate) fn find_flow_edge(
		rx: &mut Transaction<'_>,
		edge: FlowEdgeId,
	) -> Result<Option<FlowEdge>, ValueError> {
		let Some(multi) = rx.get(&[FlowEdgeKey::new(edge).into()])?.pop().flatten() else {
			return Ok(None);
		};

		let bytes = EncodedCatalogRow::try_from(multi.bytes)?;
		let id = FlowEdgeId(flow_edge::get_id(&bytes));
		let flow = FlowId(flow_edge::get_flow(&bytes));
		let source = OperatorId(flow_edge::get_source(&bytes));
		let target = OperatorId(flow_edge::get_target(&bytes));

		Ok(Some(FlowEdge {
			id,
			flow,
			source,
			target,
		}))
	}
}

#[cfg(test)]
pub mod tests;

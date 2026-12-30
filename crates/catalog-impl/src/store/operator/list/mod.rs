// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::from_bytes;
use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	flow::operator::{FlowNode, OperatorDef},
	interface::catalog::flow::{FlowId, OperatorId},
	internal,
	key::{
		any::TaggedKey,
		operator::key::{OperatorByFlowKey, OperatorKey},
	},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{error::ValueError, fragment::sources::WithSources};

use crate::{
	CatalogStore,
	store::operator::shape::{operator, operator_by_flow},
};

impl CatalogStore {
	pub fn list_operators_by_flow(rx: &mut Transaction<'_>, flow_id: FlowId) -> Result<Vec<FlowNode>, ValueError> {
		let mut node_ids = Vec::new();
		{
			let stream = rx.range(OperatorByFlowKey::full_scan(flow_id), RangeScope::All, 1024)?;
			for entry in stream {
				let multi = entry?;
				node_ids.push(OperatorId(operator_by_flow::get_id(EncodedCatalogRow::view(
					&multi.bytes,
				))));
			}
		}

		let mut operators = Vec::new();
		for operator_id in node_ids {
			if let Some(operator) = Self::find_operator(rx, operator_id)? {
				operators.push(operator);
			}
		}

		Ok(operators)
	}

	pub(crate) fn list_operators_all(rx: &mut Transaction<'_>) -> Result<Vec<(FlowId, FlowNode)>, ValueError> {
		let mut result = Vec::new();

		let stream = rx.range(OperatorKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let entry = entry?;
			if let TaggedKey::Operator(operator_key) = &entry.key {
				let operator_id = operator_key.operator;
				let flow_id = FlowId(operator::get_flow(EncodedCatalogRow::view(&entry.bytes)));
				let ty = from_bytes::<WithSources<OperatorDef>>(
					operator::get_data(EncodedCatalogRow::view(&entry.bytes)).as_ref(),
				)
				.map_err(|e| {
					ValueError(Box::new(internal!("Failed to deserialize OperatorDef: {}", e)))
				})?
				.value;

				result.push((flow_id, FlowNode::new(operator_id, ty)));
			}
		}

		Ok(result)
	}
}

#[cfg(test)]
pub mod tests;

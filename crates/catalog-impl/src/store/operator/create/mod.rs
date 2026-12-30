// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::to_stdvec;
use reifydb_model::{
	flow::operator::FlowNode,
	interface::catalog::flow::FlowId,
	internal,
	key::operator::key::{OperatorByFlowKey, OperatorKey},
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, fragment::sources::WithSources, value::blob::Blob};

use crate::{
	CatalogStore,
	store::operator::shape::{operator, operator_by_flow},
};

impl CatalogStore {
	pub(crate) fn create_operator(
		txn: &mut AdminTransaction,
		flow: FlowId,
		node: &FlowNode,
	) -> Result<(), ValueError> {
		let data = to_stdvec(&WithSources {
			value: &node.ty,
		})
		.map_err(|e| ValueError(Box::new(internal!("Failed to serialize OperatorDef: {}", e))))?;

		let mut row = operator::allocate();
		operator::set_id(&mut row, u64::from(node.id));
		operator::set_flow(&mut row, u64::from(flow));
		operator::set_type(&mut row, node.ty.discriminator());
		operator::set_data(&mut row, &Blob::from(data));

		txn.set(vec![(OperatorKey::new(node.id).into(), row.freeze().into())])?;

		let mut index_row = operator_by_flow::allocate();
		operator_by_flow::set_flow(&mut index_row, u64::from(flow));
		operator_by_flow::set_id(&mut index_row, u64::from(node.id));

		txn.set(vec![(OperatorByFlowKey::new(flow, node.id).into(), index_row.freeze().into())])?;

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;

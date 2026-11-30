// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::flow::{FlowId, OperatorId},
	key::operator::key::{OperatorByFlowKey, OperatorKey},
};
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::operator::shape::operator};

impl CatalogStore {
	pub(crate) fn drop_operator(txn: &mut AdminTransaction, operator_id: OperatorId) -> Result<(), ValueError> {
		let Some(multi) = txn.get(&[OperatorKey::new(operator_id).into()])?.pop().flatten() else {
			return Ok(());
		};
		let flow = FlowId(operator::get_flow(&EncodedCatalogRow::try_from(multi.bytes)?));

		Self::unlink_node(txn, operator_id, flow)
	}

	#[inline]
	fn unlink_node(txn: &mut AdminTransaction, operator_id: OperatorId, flow: FlowId) -> Result<(), ValueError> {
		txn.remove(vec![(OperatorKey::new(operator_id).into(), None)])?;
		txn.remove(vec![(OperatorByFlowKey::new(flow, operator_id).into(), None)])?;
		Ok(())
	}
}

#[cfg(test)]
pub mod tests;

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::flow::{FlowId, FlowStatus},
	key::flow::FlowKey,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::flow::shape::flow};

impl CatalogStore {
	pub(crate) fn poison_flow(
		txn: &mut AdminTransaction,
		flow_id: FlowId,
		reason: String,
	) -> Result<(), ValueError> {
		let Some(flow) = Self::find_flow(&mut Transaction::Admin(&mut *txn), flow_id)? else {
			return Ok(());
		};
		if flow.status != FlowStatus::Active {
			return Ok(());
		}
		let status = FlowStatus::Poisoned {
			reason,
		};

		let mut row = flow::allocate();
		flow::set_id(&mut row, flow_id.0);
		flow::set_namespace(&mut row, flow.namespace.0);
		flow::set_name(&mut row, &flow.name);
		flow::set_status(&mut row, status.to_u8());
		if let Some(reason) = status.reason() {
			flow::set_reason(&mut row, reason);
		}

		txn.set(vec![(FlowKey::new(flow_id).into(), row.freeze().into())])?;

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;

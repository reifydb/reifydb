// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::from_bytes;
use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	flow::operator::{FlowNode, OperatorDef},
	interface::catalog::flow::OperatorId,
	internal,
	key::operator::key::OperatorKey,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::sources::WithSources};

use crate::{CatalogStore, store::operator::shape::operator};

impl CatalogStore {
	pub(crate) fn find_operator(
		rx: &mut Transaction<'_>,
		operator_id: OperatorId,
	) -> Result<Option<FlowNode>, ValueError> {
		let Some(multi) = rx.get(&[OperatorKey::new(operator_id).into()])?.pop().flatten() else {
			return Ok(None);
		};

		let bytes = EncodedCatalogRow::try_from(multi.bytes)?;
		let id = OperatorId(operator::get_id(&bytes));
		let ty = from_bytes::<WithSources<OperatorDef>>(operator::get_data(&bytes).as_ref())
			.map_err(|e| ValueError(Box::new(internal!("Failed to deserialize OperatorDef: {}", e))))?
			.value;

		Ok(Some(FlowNode::new(id, ty)))
	}
}

#[cfg(test)]
pub mod tests;

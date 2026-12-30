// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::flow::Flow,
	key::{any::TaggedKey, flow::FlowKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::flow::decode_flow};

impl CatalogStore {
	pub(crate) fn list_flows_all(rx: &mut Transaction<'_>) -> Result<Vec<Flow>, ValueError> {
		let mut result = Vec::new();

		let stream = rx.range(FlowKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let entry = entry?;
			if let TaggedKey::Flow(flow_key) = &entry.key {
				let mut flow = decode_flow(EncodedCatalogRow::view(&entry.bytes))?;
				flow.id = flow_key.flow;

				result.push(flow);
			}
		}

		Ok(result)
	}
}

#[cfg(test)]
pub mod tests;

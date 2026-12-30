// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::id::connector::SinkId,
	key::{catalog::object::SinkKey, namespace::NamespaceSinkKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_sink(txn: &mut AdminTransaction, sink_id: SinkId) -> Result<(), ValueError> {
		let sink = CatalogStore::find_sink(&mut Transaction::Admin(&mut *txn), sink_id)?;

		if let Some(sink) = sink {
			txn.remove(vec![(NamespaceSinkKey::new(sink.namespace, sink_id).into(), None)])?;

			txn.remove(vec![(SinkKey::new(sink_id).into(), None)])?;
		}

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;

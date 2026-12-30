// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::id::connector::SourceId,
	key::{catalog::object::SourceKey, namespace::NamespaceSourceKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_source(txn: &mut AdminTransaction, object_id: SourceId) -> Result<(), ValueError> {
		let source = CatalogStore::find_source(&mut Transaction::Admin(&mut *txn), object_id)?;

		if let Some(source) = source {
			txn.remove(vec![(NamespaceSourceKey::new(source.namespace, object_id).into(), None)])?;

			txn.remove(vec![(SourceKey::new(object_id).into(), None)])?;
		}

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;

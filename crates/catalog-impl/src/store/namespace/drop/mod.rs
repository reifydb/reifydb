// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::id::object::NamespaceId, key::namespace::NamespaceKey};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_namespace(txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		txn.remove(vec![(NamespaceKey::new(namespace).into(), None)])?;
		Ok(())
	}
}

#[cfg(test)]
pub mod tests;

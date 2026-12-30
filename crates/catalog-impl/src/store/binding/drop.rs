// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::id::connector::BindingId,
	key::{catalog::handler::BindingKey, namespace::NamespaceBindingKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_binding(txn: &mut AdminTransaction, binding_id: BindingId) -> Result<(), ValueError> {
		let binding = CatalogStore::find_binding(&mut Transaction::Admin(&mut *txn), binding_id)?;

		if let Some(binding) = binding {
			txn.remove(vec![(NamespaceBindingKey::new(binding.namespace, binding_id).into(), None)])?;
			txn.remove(vec![(BindingKey::new(binding_id).into(), None)])?;
		}

		Ok(())
	}
}

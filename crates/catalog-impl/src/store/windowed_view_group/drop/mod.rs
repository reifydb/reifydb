// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::id::object::WindowedViewGroupId,
	key::{catalog::object::WindowedViewGroupKey, namespace::NamespaceWindowedViewGroupKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_windowed_view_group(
		txn: &mut AdminTransaction,
		group_id: WindowedViewGroupId,
	) -> Result<(), ValueError> {
		let group = CatalogStore::find_windowed_view_group(&mut Transaction::Admin(&mut *txn), group_id)?;

		if let Some(group) = group {
			txn.remove(vec![(NamespaceWindowedViewGroupKey::new(group.namespace, group_id).into(), None)])?;

			txn.remove(vec![(WindowedViewGroupKey::new(group_id).into(), None)])?;
		}

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;

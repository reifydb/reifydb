// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::id::object::DurableSubscriptionId,
	key::{catalog::object::DurableSubscriptionKey, namespace::NamespaceDurableSubscriptionKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_durable_subscription(
		txn: &mut AdminTransaction,
		subscription_id: DurableSubscriptionId,
	) -> Result<(), ValueError> {
		let subscription =
			CatalogStore::find_durable_subscription(&mut Transaction::Admin(&mut *txn), subscription_id)?;

		if let Some(subscription) = subscription {
			txn.remove(vec![(
				NamespaceDurableSubscriptionKey::new(subscription.namespace, subscription_id).into(),
				None,
			)])?;

			txn.remove(vec![(DurableSubscriptionKey::new(subscription_id).into(), None)])?;
		}

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;

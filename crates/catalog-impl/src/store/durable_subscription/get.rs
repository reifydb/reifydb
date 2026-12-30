// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{durable_subscription::DurableSubscription, id::object::DurableSubscriptionId},
	internal,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_durable_subscription(
		rx: &mut Transaction<'_>,
		subscription: DurableSubscriptionId,
	) -> Result<DurableSubscription, ValueError> {
		CatalogStore::find_durable_subscription(rx, subscription)?.ok_or_else(|| {
			ValueError(Box::new(internal!(
				"DurableSubscription with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				subscription
			)))
		})
	}
}

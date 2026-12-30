// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	interface::catalog::{
		durable_subscription::DurableSubscription,
		id::object::{DurableSubscriptionId, NamespaceId, ViewId},
	},
	key::catalog::object::DurableSubscriptionKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use super::CatalogCache;
use crate::store::durable_subscription::shape::durable_subscription;

pub(crate) fn load_durable_subscriptions(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let range = DurableSubscriptionKey::full_scan();
	let stream = rx.range(range, RangeScope::All, 1024)?;

	for entry in stream {
		let multi = entry?;
		let version = multi.version;
		let subscription = convert_durable_subscription(multi)?;
		catalog.set_durable_subscription(subscription.id, version, Some(subscription));
	}

	Ok(())
}

fn convert_durable_subscription<K>(multi: MultiVersionRow<K>) -> Result<DurableSubscription, ValueError> {
	let bytes = EncodedCatalogRow::from(multi.bytes);
	Ok(DurableSubscription {
		id: DurableSubscriptionId(durable_subscription::get_id(&bytes)),
		namespace: NamespaceId(durable_subscription::get_namespace(&bytes)),
		name: durable_subscription::get_name(&bytes).to_string(),
		owner: durable_subscription::get_owner(&bytes),
		view: ViewId(durable_subscription::get_view(&bytes)),
	})
}

#[cfg(test)]
mod tests;

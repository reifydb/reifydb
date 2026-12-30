// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::{
		durable_subscription::DurableSubscription,
		id::object::{DurableSubscriptionId, NamespaceId, ViewId},
	},
	key::catalog::object::DurableSubscriptionKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::durable_subscription::shape::durable_subscription};

impl CatalogStore {
	pub(crate) fn list_durable_subscriptions_all(
		rx: &mut Transaction<'_>,
	) -> Result<Vec<DurableSubscription>, ValueError> {
		let mut result = Vec::new();

		let stream = rx.range(DurableSubscriptionKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let entry = entry?;
			let bytes = EncodedCatalogRow::view(&entry.bytes);

			result.push(DurableSubscription {
				id: DurableSubscriptionId(durable_subscription::get_id(bytes)),
				namespace: NamespaceId(durable_subscription::get_namespace(bytes)),
				name: durable_subscription::get_name(bytes).to_string(),
				owner: durable_subscription::get_owner(bytes),
				view: ViewId(durable_subscription::get_view(bytes)),
			});
		}

		Ok(result)
	}
}

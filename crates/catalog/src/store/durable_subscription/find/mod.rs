// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::{
		durable_subscription::DurableSubscription,
		id::object::{DurableSubscriptionId, NamespaceId, ViewId},
	},
	key::{catalog::object::DurableSubscriptionKey, namespace::NamespaceDurableSubscriptionKey},
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::durable_subscription::shape::{durable_subscription, durable_subscription_namespace},
};

impl CatalogStore {
	pub(crate) fn find_durable_subscription(
		rx: &mut Transaction<'_>,
		id: DurableSubscriptionId,
	) -> Result<Option<DurableSubscription>, ValueError> {
		let Some(multi) = rx.get(&[DurableSubscriptionKey::new(id).into()])?.pop().flatten() else {
			return Ok(None);
		};

		let bytes = EncodedCatalogRow::try_from(multi.bytes)?;
		Ok(Some(DurableSubscription {
			id: DurableSubscriptionId(durable_subscription::get_id(&bytes)),
			namespace: NamespaceId(durable_subscription::get_namespace(&bytes)),
			name: durable_subscription::get_name(&bytes).to_string(),
			owner: durable_subscription::get_owner(&bytes),
			view: ViewId(durable_subscription::get_view(&bytes)),
		}))
	}

	pub(crate) fn find_durable_subscription_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl AsRef<str>,
	) -> Result<Option<DurableSubscription>, ValueError> {
		let name = name.as_ref();
		let mut stream =
			rx.range(NamespaceDurableSubscriptionKey::full_scan(namespace), RangeScope::All, 1024)?;

		let mut found_subscription = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let subscription_name = durable_subscription_namespace::get_name(bytes);
			if name == subscription_name {
				found_subscription =
					Some(DurableSubscriptionId(durable_subscription_namespace::get_id(bytes)));
				break;
			}
		}

		drop(stream);

		let Some(subscription) = found_subscription else {
			return Ok(None);
		};

		Ok(Some(Self::get_durable_subscription(rx, subscription)?))
	}
}

#[cfg(test)]
pub mod tests;

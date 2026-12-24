// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		durable_subscription::DurableSubscription,
		id::object::{DurableSubscriptionId, NamespaceId},
	},
};

use crate::cache::{CatalogCache, MultiVersionDurableSubscription};

impl CatalogCache {
	pub fn find_durable_subscription_at(
		&self,
		subscription: DurableSubscriptionId,
		version: CommitVersion,
	) -> Option<DurableSubscription> {
		self.durable_subscriptions.get(&subscription).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_durable_subscription_by_name_at(
		&self,
		namespace: NamespaceId,
		name: &str,
		version: CommitVersion,
	) -> Option<DurableSubscription> {
		self.durable_subscriptions_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let subscription_id = *entry.value();
			self.find_durable_subscription_at(subscription_id, version)
		})
	}

	pub fn find_durable_subscription(&self, subscription: DurableSubscriptionId) -> Option<DurableSubscription> {
		self.durable_subscriptions.get(&subscription).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn find_durable_subscription_by_name(
		&self,
		namespace: NamespaceId,
		name: &str,
	) -> Option<DurableSubscription> {
		self.durable_subscriptions_by_name.get(&(namespace, name.to_string())).and_then(|entry| {
			let subscription_id = *entry.value();
			self.find_durable_subscription(subscription_id)
		})
	}

	pub fn set_durable_subscription(
		&self,
		id: DurableSubscriptionId,
		version: CommitVersion,
		subscription: Option<DurableSubscription>,
	) {
		let _guard = self.write_lock.lock();
		if let Some(entry) = self.durable_subscriptions.get(&id)
			&& let Some(pre) = entry.value().get_latest()
		{
			self.durable_subscriptions_by_name.remove(&(pre.namespace, pre.name.clone()));
		}

		let multi = self.durable_subscriptions.get_or_insert_with(id, MultiVersionDurableSubscription::new);
		if let Some(new) = subscription {
			self.durable_subscriptions_by_name.insert((new.namespace, new.name.clone()), id);
			multi.value().insert(version, new);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
pub mod tests;

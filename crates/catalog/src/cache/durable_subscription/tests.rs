// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::object::ViewId;
use reifydb_value::value::identity::IdentityId;

use super::*;

fn create_test_subscription(id: DurableSubscriptionId, namespace: NamespaceId, name: &str) -> DurableSubscription {
	DurableSubscription {
		id,
		namespace,
		name: name.to_string(),
		owner: IdentityId::root(),
		view: ViewId(1),
	}
}

#[test]
fn test_set_and_find_durable_subscription() {
	let catalog = CatalogCache::new();
	let subscription_id = DurableSubscriptionId(1);
	let namespace_id = NamespaceId::SYSTEM;
	let subscription = create_test_subscription(subscription_id, namespace_id, "test_feed");

	catalog.set_durable_subscription(subscription_id, CommitVersion(1), Some(subscription.clone()));

	let found = catalog.find_durable_subscription_at(subscription_id, CommitVersion(1));
	assert_eq!(found, Some(subscription.clone()));

	let found = catalog.find_durable_subscription_at(subscription_id, CommitVersion(5));
	assert_eq!(found, Some(subscription));

	let found = catalog.find_durable_subscription_at(subscription_id, CommitVersion(0));
	assert_eq!(found, None);
}

#[test]
fn test_find_durable_subscription_by_name() {
	let catalog = CatalogCache::new();
	let subscription_id = DurableSubscriptionId(1);
	let namespace_id = NamespaceId::SYSTEM;
	let subscription = create_test_subscription(subscription_id, namespace_id, "named_feed");

	catalog.set_durable_subscription(subscription_id, CommitVersion(1), Some(subscription.clone()));

	let found = catalog.find_durable_subscription_by_name_at(namespace_id, "named_feed", CommitVersion(1));
	assert_eq!(found, Some(subscription));

	let found = catalog.find_durable_subscription_by_name_at(namespace_id, "wrong_name", CommitVersion(1));
	assert_eq!(found, None);

	let found = catalog.find_durable_subscription_by_name_at(NamespaceId::DEFAULT, "named_feed", CommitVersion(1));
	assert_eq!(found, None);
}

#[test]
fn test_durable_subscription_deletion() {
	let catalog = CatalogCache::new();
	let subscription_id = DurableSubscriptionId(1);
	let namespace_id = NamespaceId::SYSTEM;

	let subscription = create_test_subscription(subscription_id, namespace_id, "deletable_feed");
	catalog.set_durable_subscription(subscription_id, CommitVersion(1), Some(subscription.clone()));

	assert_eq!(catalog.find_durable_subscription_at(subscription_id, CommitVersion(1)), Some(subscription.clone()));
	assert!(catalog
		.find_durable_subscription_by_name_at(namespace_id, "deletable_feed", CommitVersion(1))
		.is_some());

	catalog.set_durable_subscription(subscription_id, CommitVersion(2), None);

	assert_eq!(catalog.find_durable_subscription_at(subscription_id, CommitVersion(2)), None);
	assert!(catalog
		.find_durable_subscription_by_name_at(namespace_id, "deletable_feed", CommitVersion(2))
		.is_none());

	assert_eq!(catalog.find_durable_subscription_at(subscription_id, CommitVersion(1)), Some(subscription));
}

#[test]
fn test_multiple_durable_subscriptions_in_namespace() {
	let catalog = CatalogCache::new();
	let namespace_id = NamespaceId::SYSTEM;

	let one = create_test_subscription(DurableSubscriptionId(1), namespace_id, "feed1");
	let two = create_test_subscription(DurableSubscriptionId(2), namespace_id, "feed2");

	catalog.set_durable_subscription(DurableSubscriptionId(1), CommitVersion(1), Some(one.clone()));
	catalog.set_durable_subscription(DurableSubscriptionId(2), CommitVersion(1), Some(two.clone()));

	assert_eq!(catalog.find_durable_subscription_by_name_at(namespace_id, "feed1", CommitVersion(1)), Some(one));
	assert_eq!(catalog.find_durable_subscription_by_name_at(namespace_id, "feed2", CommitVersion(1)), Some(two));
}

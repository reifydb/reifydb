// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::id::object::{DurableSubscriptionId, ViewId},
	key::{catalog::object::DurableSubscriptionKey, namespace::NamespaceDurableSubscriptionKey},
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};

use crate::{
	CatalogStore,
	test_utils::{create_durable_subscription, create_namespace},
};

#[test]
fn test_drop_durable_subscription() {
	let mut txn = create_test_admin_transaction();
	let ns = create_namespace(&mut txn, "test_namespace");
	let subscription = create_durable_subscription(&mut txn, "test_namespace", "drop_test_feed", ViewId(1));
	let kept = create_durable_subscription(&mut txn, "test_namespace", "kept_feed", ViewId(2));

	assert!(CatalogStore::find_durable_subscription(&mut Transaction::Admin(&mut txn), subscription.id)
		.unwrap()
		.is_some());
	assert!(CatalogStore::find_durable_subscription_by_name(
		&mut Transaction::Admin(&mut txn),
		ns.id(),
		"drop_test_feed"
	)
	.unwrap()
	.is_some());

	CatalogStore::drop_durable_subscription(&mut txn, subscription.id).unwrap();

	assert!(CatalogStore::find_durable_subscription(&mut Transaction::Admin(&mut txn), subscription.id)
		.unwrap()
		.is_none());

	let links = txn
		.range(NamespaceDurableSubscriptionKey::full_scan(ns.id()), RangeScope::All, 1024)
		.unwrap()
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(links.len(), 1, "the dropped subscription must leave no namespace link behind");

	let rows = txn
		.range(DurableSubscriptionKey::full_scan(), RangeScope::All, 1024)
		.unwrap()
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(rows.len(), 1, "the dropped subscription must leave no row behind");

	let listed = CatalogStore::list_durable_subscriptions_all(&mut Transaction::Admin(&mut txn)).unwrap();
	assert_eq!(listed, vec![kept]);
}

#[test]
fn test_drop_nonexistent_durable_subscription() {
	let mut txn = create_test_admin_transaction();

	CatalogStore::drop_durable_subscription(&mut txn, DurableSubscriptionId(999)).unwrap();
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::id::object::ViewId;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::identity::IdentityId;

use crate::{
	CatalogStore,
	test_utils::{create_durable_subscription, create_namespace, ensure_test_namespace},
};

#[test]
fn test_find_durable_subscription_by_name_ok() {
	let mut txn = create_test_admin_transaction();
	let _namespace_one = create_namespace(&mut txn, "namespace_one");
	let namespace_two = create_namespace(&mut txn, "namespace_two");

	create_durable_subscription(&mut txn, "namespace_one", "feed_one", ViewId(1));
	let expected = create_durable_subscription(&mut txn, "namespace_two", "feed_two", ViewId(2));

	let result = CatalogStore::find_durable_subscription_by_name(
		&mut Transaction::Admin(&mut txn),
		namespace_two.id(),
		"feed_two",
	)
	.unwrap()
	.unwrap();
	assert_eq!(result, expected);
	assert_eq!(result.name, "feed_two");
	assert_eq!(result.namespace, namespace_two.id());
	assert_eq!(result.owner, IdentityId::root());
	assert_eq!(result.view, ViewId(2));
}

#[test]
fn test_find_durable_subscription_by_name_empty() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let result = CatalogStore::find_durable_subscription_by_name(
		&mut Transaction::Admin(&mut txn),
		test_namespace.id(),
		"some_feed",
	)
	.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_find_durable_subscription_by_name_not_found() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	create_durable_subscription(&mut txn, "test_namespace", "feed_one", ViewId(1));
	create_durable_subscription(&mut txn, "test_namespace", "feed_two", ViewId(2));

	let result = CatalogStore::find_durable_subscription_by_name(
		&mut Transaction::Admin(&mut txn),
		test_namespace.id(),
		"feed_three",
	)
	.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_find_durable_subscription_by_name_different_namespace() {
	let mut txn = create_test_admin_transaction();
	let _namespace_one = create_namespace(&mut txn, "namespace_one");
	let namespace_two = create_namespace(&mut txn, "namespace_two");

	create_durable_subscription(&mut txn, "namespace_one", "my_feed", ViewId(1));

	let result = CatalogStore::find_durable_subscription_by_name(
		&mut Transaction::Admin(&mut txn),
		namespace_two.id(),
		"my_feed",
	)
	.unwrap();
	assert!(result.is_none());
}

#[test]
fn test_find_durable_subscription_by_name_case_sensitive() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	create_durable_subscription(&mut txn, "test_namespace", "MyFeed", ViewId(1));

	let result = CatalogStore::find_durable_subscription_by_name(
		&mut Transaction::Admin(&mut txn),
		test_namespace.id(),
		"myfeed",
	)
	.unwrap();
	assert!(result.is_none());

	let result = CatalogStore::find_durable_subscription_by_name(
		&mut Transaction::Admin(&mut txn),
		test_namespace.id(),
		"MyFeed",
	)
	.unwrap();
	assert!(result.is_some());
}

#[test]
fn test_find_durable_subscription_by_id() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);

	let subscription = create_durable_subscription(&mut txn, "test_namespace", "test_feed", ViewId(4));

	let result = CatalogStore::find_durable_subscription(&mut Transaction::Admin(&mut txn), subscription.id)
		.unwrap()
		.unwrap();
	assert_eq!(result.id, subscription.id);
	assert_eq!(result.name, "test_feed");
	assert_eq!(result.view, ViewId(4));
}

#[test]
fn test_find_durable_subscription_by_id_not_found() {
	let mut txn = create_test_admin_transaction();

	let result = CatalogStore::find_durable_subscription(&mut Transaction::Admin(&mut txn), 999.into()).unwrap();
	assert!(result.is_none());
}

#[test]
fn test_list_durable_subscriptions_all() {
	let mut txn = create_test_admin_transaction();
	create_namespace(&mut txn, "namespace_one");
	create_namespace(&mut txn, "namespace_two");

	assert!(CatalogStore::list_durable_subscriptions_all(&mut Transaction::Admin(&mut txn)).unwrap().is_empty());

	let one = create_durable_subscription(&mut txn, "namespace_one", "feed_one", ViewId(1));
	let two = create_durable_subscription(&mut txn, "namespace_two", "feed_two", ViewId(2));

	let mut listed = CatalogStore::list_durable_subscriptions_all(&mut Transaction::Admin(&mut txn)).unwrap();
	listed.sort_by_key(|subscription| subscription.id);
	assert_eq!(listed, vec![one, two]);
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	bootstrap::load_catalog_cache, cache::CatalogCache, catalog::durable_subscription::DurableSubscriptionToCreate,
};
use reifydb_core::interface::catalog::id::object::{DurableSubscriptionId, NamespaceId, ViewId};
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{fragment::Fragment, value::identity::IdentityId};

#[test]
fn uncommitted_create_is_visible_within_txn() {
	// The create path must see its own pending subscription by name, by id and by view, otherwise a second create
	// in one txn would not clash.
	let t = TestEngine::new();
	let catalog = t.catalog();
	let namespace = create_namespace(&t, "ds_create_a");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let id = catalog.next_durable_subscription_id(&mut txn).unwrap();
	let subscription =
		catalog.create_durable_subscription(&mut txn, id, mk_subscription(namespace, "feed")).unwrap();

	let by_name = catalog
		.find_durable_subscription_by_name(&mut Transaction::Admin(&mut txn), namespace, "feed")
		.unwrap();
	assert_eq!(by_name, Some(subscription.clone()));

	let by_id = catalog.find_durable_subscription(&mut Transaction::Admin(&mut txn), subscription.id).unwrap();
	assert_eq!(by_id, Some(subscription.clone()));

	let by_view = catalog.find_durable_subscription_by_view(&mut Transaction::Admin(&mut txn), ViewId(77)).unwrap();
	assert_eq!(by_view, Some(subscription.clone()));
	let other_view =
		catalog.find_durable_subscription_by_view(&mut Transaction::Admin(&mut txn), ViewId(78)).unwrap();
	assert_eq!(other_view, None);

	let got = catalog.get_durable_subscription(&mut Transaction::Admin(&mut txn), subscription.id).unwrap();
	assert_eq!(got, subscription);
}

#[test]
fn get_of_a_missing_subscription_is_an_error() {
	// A get by id must never invent a subscription: a missing id is a catalog inconsistency and must surface.
	let t = TestEngine::new();
	let catalog = t.catalog();

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let result = catalog.get_durable_subscription(&mut Transaction::Admin(&mut txn), DurableSubscriptionId(999));
	assert!(result.is_err());
	let found = catalog
		.find_durable_subscription(&mut Transaction::Admin(&mut txn), DurableSubscriptionId(999))
		.unwrap();
	assert_eq!(found, None);
}

#[test]
fn rolled_back_create_is_invisible_to_new_txn() {
	// A rolled back subscription must leave nothing behind in storage or cache.
	let t = TestEngine::new();
	let catalog = t.catalog();
	let namespace = create_namespace(&t, "ds_create_b");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let id = catalog.next_durable_subscription_id(&mut txn).unwrap();
	catalog.create_durable_subscription(&mut txn, id, mk_subscription(namespace, "feed")).unwrap();
	txn.rollback().unwrap();

	let mut probe = t.begin_admin(IdentityId::system()).unwrap();
	let found = catalog
		.find_durable_subscription_by_name(&mut Transaction::Admin(&mut probe), namespace, "feed")
		.unwrap();
	assert!(found.is_none(), "rolled-back subscription still visible: {:?}", found);
	assert!(catalog.cache().find_durable_subscription_by_name(namespace, "feed").is_none());
}

#[test]
fn committed_create_is_visible_via_materialized_in_new_txn() {
	// Without the post-commit interceptor arm the cache would miss the subscription and every read would hit
	// storage.
	let t = TestEngine::new();
	let catalog = t.catalog();
	let namespace = create_namespace(&t, "ds_create_c");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let id = catalog.next_durable_subscription_id(&mut txn).unwrap();
	let subscription =
		catalog.create_durable_subscription(&mut txn, id, mk_subscription(namespace, "feed")).unwrap();
	txn.commit().unwrap();

	let mut probe = t.begin_admin(IdentityId::system()).unwrap();
	let found = catalog
		.find_durable_subscription_by_name(&mut Transaction::Admin(&mut probe), namespace, "feed")
		.unwrap()
		.expect("subscription missing in new txn");
	assert_eq!(found, subscription);

	let cached = catalog
		.cache()
		.find_durable_subscription_by_name(namespace, "feed")
		.expect("subscription missing in catalog cache after commit");
	assert_eq!(cached, subscription);
	assert_eq!(catalog.cache().find_durable_subscription(subscription.id), Some(subscription));
}

#[test]
fn restart_recovery_repopulates_materialized_catalog() {
	// The loader must rebuild the subscription with its owner and view after a restart.
	let t = TestEngine::new();
	let catalog = t.catalog();
	let namespace = create_namespace(&t, "ds_create_d");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let id = catalog.next_durable_subscription_id(&mut txn).unwrap();
	let subscription =
		catalog.create_durable_subscription(&mut txn, id, mk_subscription(namespace, "feed")).unwrap();
	txn.commit().unwrap();

	let fresh = CatalogCache::new();
	load_catalog_cache(t.inner().multi(), t.inner().single(), &fresh, &t.inner().services().runtime_context)
		.unwrap();

	let reloaded = fresh
		.find_durable_subscription_by_name(namespace, "feed")
		.expect("subscription missing in rebuilt cache");
	assert_eq!(reloaded, subscription);
	assert_eq!(reloaded.owner, IdentityId::root());
	assert_eq!(reloaded.view, ViewId(77));
}

fn create_namespace(t: &TestEngine, name: &str) -> NamespaceId {
	t.admin(&format!("CREATE NAMESPACE {name}"));
	let mut probe = t.begin_admin(IdentityId::system()).unwrap();
	t.catalog().find_namespace_by_name(&mut Transaction::Admin(&mut probe), name).unwrap().unwrap().id()
}

fn mk_subscription(namespace: NamespaceId, name: &str) -> DurableSubscriptionToCreate {
	DurableSubscriptionToCreate {
		name: Fragment::internal(name),
		namespace,
		owner: IdentityId::root(),
		view: ViewId(77),
	}
}

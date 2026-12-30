// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::durable_subscription::DurableSubscriptionToCreate;
use reifydb_catalog_impl::cache_of;
use reifydb_model::interface::catalog::id::object::{NamespaceId, ViewId};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{fragment::Fragment, value::identity::IdentityId};

#[test]
fn dropped_subscription_is_gone_from_the_cache_after_commit() {
	// A committed drop must clear the cache entry and the by-name index, otherwise readers keep consuming a dropped
	// subscription.
	let t = TestEngine::new();
	let catalog = t.catalog();
	let namespace = create_namespace(&t, "ds_drop_a");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let id = catalog.next_durable_subscription_id(&mut txn).unwrap();
	let subscription =
		catalog.create_durable_subscription(&mut txn, id, mk_subscription(namespace, "feed")).unwrap();
	txn.commit().unwrap();
	assert!(cache_of(&catalog).find_durable_subscription_by_name(namespace, "feed").is_some());

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	catalog.drop_durable_subscription_row(&mut txn, subscription.clone()).unwrap();
	txn.commit().unwrap();

	assert!(cache_of(&catalog).find_durable_subscription_by_name(namespace, "feed").is_none());
	assert!(cache_of(&catalog).find_durable_subscription(subscription.id).is_none());

	let mut probe = t.begin_admin(IdentityId::system()).unwrap();
	let found = catalog
		.find_durable_subscription_by_name(&mut Transaction::Admin(&mut probe), namespace, "feed")
		.unwrap();
	assert!(found.is_none(), "dropped subscription still visible: {:?}", found);
	let listed = catalog.list_durable_subscriptions_all(&mut Transaction::Admin(&mut probe)).unwrap();
	assert!(listed.is_empty(), "dropped subscription still listed: {:?}", listed);
}

#[test]
fn uncommitted_drop_hides_the_subscription_within_its_txn_only() {
	// The dropping txn must stop seeing the subscription by name and by view, while the cache keeps it until
	// the commit.
	let t = TestEngine::new();
	let catalog = t.catalog();
	let namespace = create_namespace(&t, "ds_drop_b");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let id = catalog.next_durable_subscription_id(&mut txn).unwrap();
	let subscription =
		catalog.create_durable_subscription(&mut txn, id, mk_subscription(namespace, "feed")).unwrap();
	txn.commit().unwrap();

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	catalog.drop_durable_subscription_row(&mut txn, subscription.clone()).unwrap();

	let by_name = catalog
		.find_durable_subscription_by_name(&mut Transaction::Admin(&mut txn), namespace, "feed")
		.unwrap();
	assert_eq!(by_name, None);
	let by_view = catalog.find_durable_subscription_by_view(&mut Transaction::Admin(&mut txn), ViewId(77)).unwrap();
	assert_eq!(by_view, None);

	txn.rollback().unwrap();

	let mut probe = t.begin_admin(IdentityId::system()).unwrap();
	let found = catalog
		.find_durable_subscription_by_name(&mut Transaction::Admin(&mut probe), namespace, "feed")
		.unwrap();
	assert_eq!(found, Some(subscription), "a rolled back drop must leave the subscription in place");
}

#[test]
fn recreate_after_drop_in_one_txn_is_found_by_name() {
	// The newest pending change must decide a by-name lookup, otherwise a name dropped and created again is lost.
	let t = TestEngine::new();
	let catalog = t.catalog();
	let namespace = create_namespace(&t, "ds_drop_c");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let id = catalog.next_durable_subscription_id(&mut txn).unwrap();
	let first = catalog.create_durable_subscription(&mut txn, id, mk_subscription(namespace, "feed")).unwrap();
	txn.commit().unwrap();

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	catalog.drop_durable_subscription_row(&mut txn, first.clone()).unwrap();
	let id = catalog.next_durable_subscription_id(&mut txn).unwrap();
	let second = catalog.create_durable_subscription(&mut txn, id, mk_subscription(namespace, "feed")).unwrap();
	assert_ne!(second.id, first.id, "the second create must get its own id");

	let found = catalog
		.find_durable_subscription_by_name(&mut Transaction::Admin(&mut txn), namespace, "feed")
		.unwrap();
	assert_eq!(found, Some(second), "the lookup must return the subscription created after the drop");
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

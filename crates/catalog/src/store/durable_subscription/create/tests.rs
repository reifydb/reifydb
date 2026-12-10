// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::id::object::{DurableSubscriptionId, NamespaceId, ViewId},
	key::namespace::NamespaceDurableSubscriptionKey,
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{fragment::Fragment, value::identity::IdentityId};

use crate::{
	CatalogStore,
	store::{
		durable_subscription::{create::DurableSubscriptionToCreate, shape::durable_subscription_namespace},
		sequence::durable_subscription::next_durable_subscription_id,
	},
	test_utils::{create_namespace, ensure_test_namespace},
};

#[test]
fn test_create_durable_subscription() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);
	let owner = IdentityId::system();

	let to_create = DurableSubscriptionToCreate {
		name: Fragment::internal("orders_feed"),
		namespace: test_namespace.id(),
		owner,
		view: ViewId(7),
	};

	let id = next_durable_subscription_id(&mut txn).unwrap();
	let result = CatalogStore::create_durable_subscription(&mut txn, id, to_create).unwrap();
	assert_eq!(result.id, DurableSubscriptionId(1));
	assert_eq!(result.namespace, NamespaceId(16385));
	assert_eq!(result.name, "orders_feed");
	assert_eq!(result.owner, owner);
	assert_ne!(result.owner, IdentityId::root());
	assert_eq!(result.view, ViewId(7));

	let found =
		CatalogStore::find_durable_subscription(&mut Transaction::Admin(&mut txn), result.id).unwrap().unwrap();
	assert_eq!(found, result);
}

#[test]
fn test_create_durable_subscription_duplicate() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let to_create = DurableSubscriptionToCreate {
		name: Fragment::internal("orders_feed"),
		namespace: test_namespace.id(),
		owner: IdentityId::root(),
		view: ViewId(7),
	};

	let id = next_durable_subscription_id(&mut txn).unwrap();
	CatalogStore::create_durable_subscription(&mut txn, id, to_create.clone()).unwrap();

	let id = next_durable_subscription_id(&mut txn).unwrap();
	let err = CatalogStore::create_durable_subscription(&mut txn, id, to_create).unwrap_err();
	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "CA_141");
	assert!(diagnostic.message.contains("durable subscription"), "{}", diagnostic.message);

	let listed = CatalogStore::list_durable_subscriptions_all(&mut Transaction::Admin(&mut txn)).unwrap();
	assert_eq!(listed.len(), 1);
}

#[test]
fn test_durable_subscription_ids_come_from_their_own_sequence() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	let mut ids = Vec::new();
	for name in ["one", "two", "three"] {
		let id = next_durable_subscription_id(&mut txn).unwrap();
		let created = CatalogStore::create_durable_subscription(
			&mut txn,
			id,
			DurableSubscriptionToCreate {
				name: Fragment::internal(name),
				namespace: test_namespace.id(),
				owner: IdentityId::root(),
				view: ViewId(1),
			},
		)
		.unwrap();
		ids.push(created.id);
	}
	assert_eq!(ids, vec![DurableSubscriptionId(1), DurableSubscriptionId(2), DurableSubscriptionId(3)]);
}

#[test]
fn test_durable_subscription_linked_to_namespace() {
	let mut txn = create_test_admin_transaction();
	let test_namespace = ensure_test_namespace(&mut txn);

	for (name, view) in [("feed_one", 1), ("feed_two", 2)] {
		let id = next_durable_subscription_id(&mut txn).unwrap();
		CatalogStore::create_durable_subscription(
			&mut txn,
			id,
			DurableSubscriptionToCreate {
				name: Fragment::internal(name),
				namespace: test_namespace.id(),
				owner: IdentityId::root(),
				view: ViewId(view),
			},
		)
		.unwrap();
	}

	let links: Vec<_> = txn
		.range(NamespaceDurableSubscriptionKey::full_scan(test_namespace.id()), RangeScope::All, 1024)
		.unwrap()
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(links.len(), 2);

	let mut seen: Vec<(u64, String)> = links
		.iter()
		.map(|link| {
			let bytes = EncodedCatalogRow::view(&link.bytes);
			(
				durable_subscription_namespace::get_id(bytes),
				durable_subscription_namespace::get_name(bytes).to_string(),
			)
		})
		.collect();
	seen.sort();
	assert_eq!(seen, vec![(1, "feed_one".to_string()), (2, "feed_two".to_string())]);
}

#[test]
fn test_create_durable_subscription_multiple_namespaces() {
	let mut txn = create_test_admin_transaction();
	let namespace_one = create_namespace(&mut txn, "namespace_one");
	let namespace_two = create_namespace(&mut txn, "namespace_two");

	for namespace in [namespace_one.id(), namespace_two.id()] {
		let id = next_durable_subscription_id(&mut txn).unwrap();
		let result = CatalogStore::create_durable_subscription(
			&mut txn,
			id,
			DurableSubscriptionToCreate {
				name: Fragment::internal("shared_name"),
				namespace,
				owner: IdentityId::root(),
				view: ViewId(1),
			},
		)
		.unwrap();
		assert_eq!(result.name, "shared_name");
		assert_eq!(result.namespace, namespace);
	}
}

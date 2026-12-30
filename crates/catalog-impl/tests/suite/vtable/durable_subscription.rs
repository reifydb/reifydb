// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::durable_subscription::DurableSubscriptionToCreate;
use reifydb_codec::result_set::ResultSet;
use reifydb_model::interface::catalog::{durable_subscription::DurableSubscription, id::object::ViewId};
use reifydb_testing::{engine::TestEngine, flow::rows::normalized_columns};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{Value, identity::IdentityId},
};

#[test]
fn durable_vtable_shows_a_stored_subscription_with_none_live_columns() {
	// A stored subscription must surface once with its catalog fields; the live columns stay none while nobody
	// consumes.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE ds_vtable_a");

	let result_sets = t.query("from system::subscription::durable");
	assert_eq!(TestEngine::row_count(&result_sets), 0, "no durable subscription exists yet");

	let subscription = create_subscription(&t, "ds_vtable_a", "feed");

	let result_sets = t.query("from system::subscription::durable");
	let result_set = result_sets.first().expect("expected at least one result set");
	assert_eq!(column(result_set, "id").len(), 1, "expected exactly one durable subscription row");
	assert_eq!(column(result_set, "id")[0].to_string(), subscription.id.0.to_string());
	assert_eq!(column(result_set, "namespace_id")[0].to_string(), subscription.namespace.0.to_string());
	assert_eq!(column(result_set, "name")[0].to_string(), "feed");
	assert_eq!(column(result_set, "owner_id")[0].to_string(), IdentityId::root().to_string());
	assert_eq!(column(result_set, "view_id")[0].to_string(), "42");
	for live in ["consumer_id", "consumer_identity", "worker", "consumer_since"] {
		assert_eq!(column(result_set, live)[0].to_string(), "none", "live column {live} must be none");
	}
}

#[test]
fn subscriptions_list_shows_a_durable_subscription_with_kind_durable() {
	// The list shows all kinds: a durable subscription must appear with its id and the kind `durable`.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE ds_vtable_b");

	let result_sets = t.query("from system::subscriptions");
	assert_eq!(TestEngine::row_count(&result_sets), 0, "no subscription exists yet");

	let subscription = create_subscription(&t, "ds_vtable_b", "feed");

	let result_sets = t.query("from system::subscriptions");
	let result_set = result_sets.first().expect("expected at least one result set");
	assert_eq!(column(result_set, "id").len(), 1, "expected exactly one subscription row");
	assert_eq!(column(result_set, "id")[0].to_string(), subscription.id.0.to_string());
	assert_eq!(column(result_set, "kind")[0].to_string(), "durable");
}

fn create_subscription(t: &TestEngine, namespace: &str, name: &str) -> DurableSubscription {
	let catalog = t.catalog();
	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let namespace =
		catalog.find_namespace_by_name(&mut Transaction::Admin(&mut txn), namespace).unwrap().unwrap().id();
	let id = catalog.next_durable_subscription_id(&mut txn).unwrap();
	let subscription = catalog
		.create_durable_subscription(
			&mut txn,
			id,
			DurableSubscriptionToCreate {
				name: Fragment::internal(name),
				namespace,
				owner: IdentityId::root(),
				view: ViewId(42),
			},
		)
		.unwrap();
	txn.commit().unwrap();
	subscription
}

fn column(result_set: &ResultSet, name: &str) -> Vec<Value> {
	normalized_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _)| column == name)
		.map(|(_, values)| values)
		.unwrap_or_else(|| panic!("missing column {name}"))
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::TestEngine;

fn stored(t: &TestEngine, predicate: &str) -> usize {
	// Counts through the system view so the assertion reads what the catalog row really holds.
	TestEngine::row_count(
		&t.query(&format!("FROM system::policies FILTER {{ name == 'orders_connect' and {predicate} }}")),
	)
}

fn create(t: &TestEngine) {
	// The namespace must exist, otherwise the scope cannot resolve to (namespace, object).
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE DURABLE SUBSCRIPTION POLICY orders_connect ON app::orders { connect: { filter { true } } }");
}

#[test]
fn a_durable_subscription_policy_is_stored_with_its_own_target() {
	// Stored as any other target, the connect check would never find the policy.
	let t = TestEngine::new();
	create(&t);

	assert_eq!(
		stored(
			&t,
			"target_type == 'durable subscription' and target_namespace == 'app' and target_object == 'orders' and enabled == true"
		),
		1
	);
	assert_eq!(stored(&t, "target_type == 'table'"), 0);
}

#[test]
fn a_durable_subscription_policy_rejects_an_operation_other_than_connect() {
	// A clause that is never enforced must be refused, and nothing must be stored.
	let t = TestEngine::new();

	let err = t.admin_err("CREATE DURABLE SUBSCRIPTION POLICY orders_connect { from: { filter { true } } }");

	assert!(err.contains("CA_086"), "{err}");
	assert!(err.contains("valid operations for durable subscription policy: connect"), "{err}");
	assert_eq!(stored(&t, "true"), 0);
}

#[test]
fn a_durable_subscription_policy_can_be_disabled_and_enabled() {
	// A disabled connect policy must be visible as disabled, otherwise access stays open.
	let t = TestEngine::new();
	create(&t);

	t.admin("ALTER DURABLE SUBSCRIPTION POLICY orders_connect DISABLE");
	assert_eq!(stored(&t, "enabled == false"), 1);

	t.admin("ALTER DURABLE SUBSCRIPTION POLICY orders_connect ENABLE");
	assert_eq!(stored(&t, "enabled == true"), 1);
}

#[test]
fn a_durable_subscription_policy_can_be_dropped() {
	// A dropped connect policy must leave no row behind that could still grant access.
	let t = TestEngine::new();
	create(&t);

	t.admin("DROP DURABLE SUBSCRIPTION POLICY orders_connect");

	assert_eq!(stored(&t, "true"), 0);
}

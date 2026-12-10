// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::{engine::TestEngine, fixture::identity::identity};
use reifydb_value::{error::Diagnostic, value::identity::IdentityId};

fn prepared() -> (TestEngine, IdentityId) {
	// The entry checks policy only, so the namespace is all the scope needs to resolve.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE app");
	let alice = identity("alice").create(&t);
	(t, alice.id)
}

fn refused(t: &TestEngine, identity: IdentityId) -> Diagnostic {
	t.inner()
		.durable_subscription_authorize_connect(identity, "app", "orders")
		.expect_err("the connect must have been refused")
		.diagnostic()
}

#[test]
fn connect_without_a_policy_is_denied_by_default() {
	// Durable subscriptions are deny by default; an open default would hand every change to any identity.
	let (t, alice) = prepared();

	let error = refused(&t, alice);

	assert_eq!(error.code, "POLICY_002", "{}", error.message);
	assert_eq!(
		error.help.as_deref(),
		Some("Define a durable subscription policy with a connect clause to allow connect operations")
	);
}

#[test]
fn a_connect_policy_whose_filter_holds_admits_the_identity() {
	// The gate must read the policy, otherwise no non-privileged identity could ever consume.
	let (t, alice) = prepared();
	t.admin("CREATE DURABLE SUBSCRIPTION POLICY orders_connect ON app::orders { connect: { filter { true } } }");

	t.inner()
		.durable_subscription_authorize_connect(alice, "app", "orders")
		.expect("a connect policy whose filter holds must admit the identity");
}

#[test]
fn a_connect_policy_whose_filter_fails_denies_the_identity() {
	// A policy that exists but does not hold must deny, and must say so with the denied code, not the missing one.
	let (t, alice) = prepared();
	t.admin("CREATE DURABLE SUBSCRIPTION POLICY orders_connect ON app::orders { connect: { filter { false } } }");

	let error = refused(&t, alice);

	assert_eq!(error.code, "POLICY_001", "{}", error.message);
	assert!(error.message.contains("orders_connect"), "the denial must name the policy: {}", error.message);
}

#[test]
fn root_connects_without_any_policy() {
	// Privileged identities bypass policies everywhere else; a different rule here would lock operators out.
	let (t, _) = prepared();

	for privileged in [IdentityId::root(), IdentityId::system()] {
		t.inner()
			.durable_subscription_authorize_connect(privileged, "app", "orders")
			.expect("a privileged identity must connect without a policy");
	}
}

#[test]
fn a_namespace_wide_connect_policy_grants_every_subscription_in_it() {
	// A namespace scope must reach the subscriptions inside it, and must not leak into another namespace.
	let (t, alice) = prepared();
	t.admin("CREATE NAMESPACE other");
	t.admin("CREATE DURABLE SUBSCRIPTION POLICY app_connect ON app { connect: { filter { true } } }");

	for name in ["orders", "payments"] {
		t.inner()
			.durable_subscription_authorize_connect(alice, "app", name)
			.unwrap_or_else(|error| panic!("the namespace policy must grant app::{name}: {error}"));
	}

	let error = t
		.inner()
		.durable_subscription_authorize_connect(alice, "other", "orders")
		.expect_err("a policy on app must not grant other::orders")
		.diagnostic();
	assert_eq!(error.code, "POLICY_002", "{}", error.message);
}

#[test]
fn a_policy_on_another_subscription_does_not_grant() {
	// An object scope that matched by namespace alone would open every subscription next to the granted one.
	let (t, alice) = prepared();
	t.admin(
		"CREATE DURABLE SUBSCRIPTION POLICY payments_connect ON app::payments { connect: { filter { true } } }",
	);

	assert_eq!(refused(&t, alice).code, "POLICY_002");
}

#[test]
fn a_disabled_connect_policy_does_not_grant() {
	// Disabling is how an operator revokes access without losing the policy text.
	let (t, alice) = prepared();
	t.admin("CREATE DURABLE SUBSCRIPTION POLICY orders_connect ON app::orders { connect: { filter { true } } }");
	t.admin("ALTER DURABLE SUBSCRIPTION POLICY orders_connect DISABLE");

	assert_eq!(refused(&t, alice).code, "POLICY_002");
}

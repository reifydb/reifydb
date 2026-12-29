// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{engine::TestEngine, fixture::identity::identity};
use reifydb_value::{params::Params, value::identity::IdentityId};

const TRANSACTIONAL: &str =
	"CREATE TRANSACTIONAL VIEW test::v { k: int32, data: utf8 } AS { FROM test::secret MAP { k, data } }";
const DEFERRED: &str = "CREATE DEFERRED VIEW test::v { k: int32, data: utf8 } AS { FROM test::secret MAP { k, data } }";
const SUBSCRIPTION: &str =
	"CREATE DURABLE SUBSCRIPTION test::v { k: int32, data: utf8 } AS { FROM test::secret MAP { k, data } }";

fn engine(from: &str) -> (TestEngine, IdentityId) {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::secret { k: int32, owner: utf8, data: utf8 } WITH { time: processing }");
	t.admin(&format!(
		"CREATE TABLE POLICY own ON test::secret {{ from: {{ {from} }}, insert: {{ filter {{ true }} }} }}"
	));
	t.command(
		"INSERT test::secret [{ k: 1, owner: 'alice', data: 'alice-note' }, { k: 2, owner: 'bob', data: 'bob-secret' }]",
	);
	let alice = identity("alice").create(&t).id;
	t.admin(
		"CREATE SESSION POLICY allow_all { admin: { filter { true } }, command: { filter { true } }, query: { filter { true } } }",
	);
	(t, alice)
}

fn refused(create: &str, catalog: &str) {
	// a pasted $identity has no caller once the view runs alone, so CREATE must refuse a non-root creator.
	let (t, alice) = engine("filter { owner == $identity.name }");
	let r = t.inner().admin_as(alice, create, Params::None);
	let err = format!("{:?}", r.error.unwrap_or_else(|| panic!("{create} by a non-root creator was accepted")));
	assert!(err.contains("POLICY_006"), "{create}: expected POLICY_006, got {err}");
	// a refused CREATE must leave nothing behind that a later write could fill.
	let rows = t.query(&format!("FROM {catalog} FILTER {{ name == 'v' }}"));
	assert_eq!(TestEngine::row_count(&rows), 0, "{create}: the refused object was still created");
}

#[test]
fn a_transactional_view_by_a_non_root_creator_over_an_identity_policy_is_refused() {
	refused(TRANSACTIONAL, "system::views");
}

#[test]
fn a_deferred_view_by_a_non_root_creator_over_an_identity_policy_is_refused() {
	refused(DEFERRED, "system::views");
}

#[test]
fn a_durable_subscription_by_a_non_root_creator_over_an_identity_policy_is_refused() {
	refused(SUBSCRIPTION, "system::subscriptions");
}

#[test]
fn a_windowed_view_group_by_a_non_root_creator_over_an_identity_policy_is_refused() {
	// a window group runs in the flow with no caller, so a pasted $identity filter must be refused like a view.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::events { id: int32, owner: utf8, ts: datetime } WITH { time: event(ts) }");
	t.admin("CREATE TABLE POLICY own ON test::events { from: { filter { owner == $identity.name } } }");
	let alice = identity("alice").create(&t).id;
	t.admin(
		"CREATE SESSION POLICY allow_all { admin: { filter { true } }, command: { filter { true } }, query: { filter { true } } }",
	);
	let group = "CREATE DEFERRED WINDOWED VIEW GROUP test::g { c: int64 } WITH { members: [ { view: test::g1, duration: 5s, pane: 1s } ] } AS { FROM test::events WINDOW ROLLING { c: math::count(id) } }";
	let r = t.inner().admin_as(alice, group, Params::None);
	let err = format!("{:?}", r.error.expect("a windowed view group over an $identity policy was accepted"));
	assert!(err.contains("POLICY_006"), "expected POLICY_006, got {err}");
	let groups = t.query("FROM system::windowed_view_groups FILTER { name == 'g' }");
	assert_eq!(TestEngine::row_count(&groups), 0, "the refused group was still created");
}

#[test]
fn a_non_root_creator_over_a_policy_without_identity_is_accepted() {
	// the refusal is only for bodies that read $identity; a policy on the row alone still yields a working view.
	let (t, alice) = engine("filter { owner == 'alice' }");
	let r = t.inner().admin_as(alice, TRANSACTIONAL, Params::None);
	assert!(r.error.is_none(), "a view over a policy without $identity was refused: {:?}", r.error);
	assert_eq!(view_data(&t), vec!["alice-note"], "the view must hold exactly what the creator can read");

	// a view with no from policy is closed to non-root readers, so the creator's rights never leak.
	let bob = identity("bob").create(&t).id;
	let r = t.inner().query_as(bob, "FROM test::v", Params::None);
	assert!(r.error.is_none(), "bob's read errored: {:?}", r.error);
	let seen: usize = r.result_sets.iter().map(|result_set| result_set.row_count()).sum();
	assert_eq!(seen, 0, "bob read alice's view");

	// maintenance on a later write must keep the creator's filter, never the writer's rights.
	let r = t.inner().command_as(
		bob,
		"INSERT test::secret [{ k: 3, owner: 'bob', data: 'bob-later' }]",
		Params::None,
	);
	assert!(r.error.is_none(), "bob's insert errored: {:?}", r.error);
	assert_eq!(view_data(&t), vec!["alice-note"], "bob's write reached alice's view");
}

fn view_data(t: &TestEngine) -> Vec<String> {
	let result_sets = t.query("FROM test::v MAP { data }");
	result_sets[0].rows().map(|row| row.get::<String>("data").unwrap().unwrap()).collect()
}

#[test]
fn identity_inside_a_string_literal_is_not_a_read_of_identity() {
	// only the $identity variable makes a body unusable in a view; the same text inside a literal is plain data.
	let (t, alice) = engine("filter { owner != '$identity' }");
	let r = t.inner().admin_as(alice, TRANSACTIONAL, Params::None);
	assert!(r.error.is_none(), "a literal mentioning $identity was refused: {:?}", r.error);
}

#[test]
fn root_over_an_identity_policy_is_accepted() {
	// root bypasses every policy, so nothing is pasted and there is no $identity to lose.
	let (t, _) = engine("filter { owner == $identity.name }");
	t.admin(TRANSACTIONAL);
	assert_eq!(TestEngine::row_count(&t.query("FROM test::v")), 2, "a root view must hold every row");
}

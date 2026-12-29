// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{engine::TestEngine, fixture::identity::identity};
use reifydb_value::params::Params;

fn copied_data(t: &TestEngine) -> Vec<String> {
	let result_sets = t.query("FROM test::copied MAP { data }");
	let mut seen: Vec<String> =
		result_sets[0].rows().map(|row| row.get::<String>("data").unwrap().expect("data is set")).collect();
	seen.sort();
	seen
}

#[test]
fn a_migration_run_by_a_user_reads_only_that_users_rows() {
	// a migration body is compiled like any statement; without the from policy it copies every owner's rows.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::secret { k: int32, owner: utf8, data: utf8 }");
	t.admin("CREATE TABLE POLICY own ON test::secret { from: { filter { owner == $identity.name } } }");
	t.admin("CREATE TABLE test::copied { k: int32, owner: utf8, data: utf8 }");
	t.admin(
		"CREATE TABLE POLICY copy_target ON test::copied { from: { filter { true } }, insert: { filter { true } } }",
	);
	t.command(
		"INSERT test::secret [{ k: 1, owner: 'alice', data: 'alice-note' }, { k: 2, owner: 'bob', data: 'bob-secret' }]",
	);
	t.admin("CREATE MIGRATION '001_copy' { INSERT test::copied FROM test::secret }");
	let alice = identity("alice").create(&t).id;
	t.admin("CREATE SESSION POLICY allow_admin { admin: { filter { true } } }");
	let r = t.inner().admin_as(alice, "MIGRATE", Params::None);
	assert!(r.error.is_none(), "alice's migrate errored: {:?}", r.error);
	assert_eq!(copied_data(&t), vec!["alice-note"], "the migration copied rows alice cannot read");
}

#[test]
fn a_migration_run_by_the_system_still_reads_every_row() {
	// the policy walk must not narrow a privileged run, otherwise system migrations lose data.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::secret { k: int32, owner: utf8, data: utf8 }");
	t.admin("CREATE TABLE POLICY own ON test::secret { from: { filter { owner == $identity.name } } }");
	t.admin("CREATE TABLE test::copied { k: int32, owner: utf8, data: utf8 }");
	t.command(
		"INSERT test::secret [{ k: 1, owner: 'alice', data: 'alice-note' }, { k: 2, owner: 'bob', data: 'bob-secret' }]",
	);
	t.admin("CREATE MIGRATION '001_copy' { INSERT test::copied FROM test::secret }");
	t.admin("MIGRATE");
	assert_eq!(copied_data(&t), vec!["alice-note", "bob-secret"], "a system migration lost rows");
}

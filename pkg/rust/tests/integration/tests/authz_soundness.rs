// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{MockClock, Params, Value, value::value::identity::IdentityId};
use reifydb_testing::{
	auth::{AuthResponseAssert, password_credentials},
	db::TestDb,
	prelude::*,
	tempdir::temp_dir,
};
use reifydb_value::params;

fn memory_db() -> TestDb {
	TestDb::builder().running_clock().memory()
}

fn id_of(db: &TestDb, name: &str) -> IdentityId {
	let result_sets = db.query(&format!("from system::identities filter {{ name == '{name}' }} map {{ id: id }}"));
	let result_set = result_sets.first().expect("identity result set");
	match result_set.rows[0].value(result_set.layout.user_columns().next().expect("id column").slot) {
		Value::IdentityId(id) => id,
		other => panic!("unexpected id value: {other:?}"),
	}
}

fn query_as(db: &TestDb, who: IdentityId, rql: &str) -> String {
	match db.query_as(who, rql, Params::None) {
		Ok(result_sets) => result_sets.iter().map(|result_set| result_set.to_string()).collect(),
		Err(error) => format!("ERR {} {}", error.0.code, error.0.message),
	}
}

fn command_as(db: &TestDb, who: IdentityId, rql: &str) -> String {
	match db.command_as(who, rql, Params::None) {
		Ok(result_sets) => result_sets.iter().map(|result_set| result_set.to_string()).collect(),
		Err(error) => format!("ERR {} {}", error.0.code, error.0.message),
	}
}

fn admin_as(db: &TestDb, who: IdentityId, rql: &str) -> String {
	match db.admin_as(who, rql, Params::None) {
		Ok(result_sets) => result_sets.iter().map(|result_set| result_set.to_string()).collect(),
		Err(error) => format!("ERR {} {}", error.0.code, error.0.message),
	}
}

fn root_admin(db: &TestDb, rql: &str) -> String {
	match db.try_admin(rql) {
		Ok(result_sets) => result_sets.iter().map(|result_set| result_set.to_string()).collect(),
		Err(error) => format!("ERR {} {}", error.0.code, error.0.message),
	}
}

fn count_as(db: &TestDb, who: IdentityId, rql: &str) -> Result<usize, String> {
	match db.query_as(who, rql, Params::None) {
		Ok(result_sets) => Ok(result_sets.iter().map(|result_set| result_set.rows.len()).sum()),
		Err(error) => Err(format!("{} {}", error.0.code, error.0.message)),
	}
}

fn bulk_table_as(db: &TestDb, who: IdentityId, table: &str, row: Params) -> String {
	let mut builder = db.engine().bulk_insert(who);
	builder.table(table).rows([row]).done();
	match builder.execute() {
		Ok(_) => String::from("accepted"),
		Err(error) => format!("ERR {} {}", error.0.code, error.0.message),
	}
}

fn guarded() -> (TestDb, IdentityId, IdentityId) {
	let db = memory_db();
	db.admin("create namespace app");
	db.admin("create table app::t { id: int32, owner: utf8, secret: utf8 }");
	db.admin("create table app::open { id: int32, owner: utf8 }");
	db.admin("create table app::nopol { id: int32, owner: utf8 }");
	db.admin("create user alice");
	db.admin("create user bob");
	db.admin(
		"create table policy t_owner on app::t { from: { filter { owner == $identity.name } }, insert: { filter { owner == $identity.name } }, update: { filter { owner == $identity.name } }, delete: { filter { owner == $identity.name } } }",
	);
	db.admin("create table policy open_all on app::open { from: { filter { true } }, insert: { filter { true } }, update: { filter { true } }, delete: { filter { true } } }");
	db.command("insert app::t [{ id: 1, owner: 'alice', secret: 'sa' }, { id: 2, owner: 'bob', secret: 'sb' }]");
	db.command("insert app::open [{ id: 1, owner: 'alice' }, { id: 2, owner: 'bob' }]");
	db.command("insert app::nopol [{ id: 1, owner: 'alice' }, { id: 2, owner: 'bob' }]");
	let alice = id_of(&db, "alice");
	let bob = id_of(&db, "bob");
	(db, alice, bob)
}

#[test]
fn a_read_policy_filters_every_read_path_of_a_plain_identity() {
	// Without the policy filter on each scan, a join, a variable or an aggregate reads the rows of another owner.
	let (db, alice, bob) = guarded();
	assert_eq!(count_as(&db, IdentityId::root(), "from app::t"), Ok(2), "control: root reads both rows");
	for rql in [
		"from app::t",
		"from app::t take 5",
		"from app::t sort { id: desc } take 1",
		"from app::open join { from app::t } as r using (id, r.id)",
		"let $x = from app::t; from $x",
	] {
		let alice_rows = query_as(&db, alice, rql);
		assert!(
			alice_rows.contains("sa") && !alice_rows.contains("sb"),
			"alice reads only her row in `{rql}`: {alice_rows}"
		);
		let bob_rows = query_as(&db, bob, rql);
		assert!(
			bob_rows.contains("sb") && !bob_rows.contains("sa"),
			"bob reads only his row in `{rql}`: {bob_rows}"
		);
	}
	let left = query_as(&db, alice, "from app::open left join { from app::t } as r using (id, r.id)");
	assert!(!left.contains("sb"), "a left join fills the hidden side with none: {left}");
	assert_eq!(count_as(&db, alice, "from app::t aggregate { math::count(id) } by { }"), Ok(1));
	let counted = query_as(&db, alice, "from app::t aggregate { math::count(id) } by { }");
	assert!(counted.contains("|         1         |"), "the aggregate counts only the visible row: {counted}");
	let returned =
		command_as(&db, alice, "update app::t { secret: 'mine' } filter { id > 0 } returning { id, secret }");
	assert!(returned.contains("mine") && !returned.contains("sb"), "returning shows only her row: {returned}");
	assert_eq!(count_as(&db, IdentityId::anonymous(), "from app::t"), Ok(0), "anonymous owns no row");
}

#[test]
fn an_object_without_a_policy_reads_empty_and_refuses_writes_for_a_plain_identity() {
	// Without deny by default, a table or a system listing nobody wrote a policy for is open to every identity.
	let (db, alice, _bob) = guarded();
	for rql in [
		"from app::nopol",
		"from system::identities",
		"from system::policies",
		"from system::tables",
		"from system::roles",
	] {
		assert_eq!(count_as(&db, alice, rql), Ok(0), "`{rql}` is closed to alice");
		assert_eq!(count_as(&db, IdentityId::anonymous(), rql), Ok(0), "`{rql}` is closed to anonymous");
	}
	let insert = command_as(&db, alice, "insert app::nopol [{ id: 4, owner: 'alice' }]");
	assert!(insert.contains("POLICY_002"), "insert without a policy is refused: {insert}");
	let bulk = bulk_table_as(&db, alice, "app::nopol", params! { id: 20, owner: "alice" });
	assert!(bulk.contains("POLICY_002"), "bulk insert without a policy is refused: {bulk}");
	command_as(&db, alice, "update app::nopol { owner: 'x' } filter { id == 1 }");
	command_as(&db, alice, "delete app::nopol filter { id == 2 }");
	let stored = root_admin(&db, "from app::nopol");
	assert!(
		stored.contains("alice") && stored.contains("bob") && !stored.contains("  x  "),
		"the rows are untouched: {stored}"
	);
}

#[test]
fn a_write_policy_refuses_rows_of_another_owner_on_insert_update_and_delete() {
	// Without the write check on the old and the new row, an identity edits, steals or removes foreign rows.
	let (db, alice, _bob) = guarded();
	let own = command_as(&db, alice, "insert app::t [{ id: 3, owner: 'alice', secret: 'x' }]");
	assert!(!own.starts_with("ERR"), "alice inserts her own row: {own}");
	let other = command_as(&db, alice, "insert app::t [{ id: 4, owner: 'bob', secret: 'x' }]");
	assert!(other.contains("POLICY_001"), "a row for bob is refused: {other}");
	let batch = command_as(
		&db,
		alice,
		"insert app::t [{ id: 8, owner: 'alice', secret: 'x' }]; insert app::t [{ id: 9, owner: 'bob', secret: 'x' }]",
	);
	assert!(batch.contains("POLICY_001"), "the batch with a foreign row is refused: {batch}");
	let give = command_as(&db, alice, "update app::t { owner: 'bob' } filter { id == 1 }");
	assert!(give.contains("POLICY_001"), "alice cannot hand her row to bob: {give}");
	command_as(&db, alice, "update app::t { secret: 'hacked' } filter { id == 2 }");
	command_as(&db, alice, "delete app::t filter { id == 2 }");
	let stored = root_admin(&db, "from app::t sort { id: asc }");
	assert!(stored.contains("sb"), "the row of bob keeps its value: {stored}");
	assert!(!stored.contains("hacked"), "no foreign row was updated: {stored}");
	assert_eq!(
		count_as(&db, IdentityId::root(), "from app::t"),
		Ok(3),
		"rows 1, 2 and 3 are stored, 4, 8 and 9 are not"
	);
}

#[test]
fn one_query_text_is_planned_per_identity_and_never_shared_from_root() {
	// Without the identity in the plan cache key, the unfiltered plan of root answers the same text for alice.
	let (db, alice, bob) = guarded();
	let rql = "from app::t map { id, secret }";
	for _ in 0..3 {
		assert_eq!(count_as(&db, IdentityId::root(), rql), Ok(2));
		let alice_rows = query_as(&db, alice, rql);
		assert!(alice_rows.contains("sa") && !alice_rows.contains("sb"), "alice after root: {alice_rows}");
		let bob_rows = query_as(&db, bob, rql);
		assert!(bob_rows.contains("sb") && !bob_rows.contains("sa"), "bob after alice: {bob_rows}");
	}
}

#[test]
fn a_policy_change_applies_to_the_next_statement() {
	// Without dropping cached plans on a policy change, a dropped or disabled policy keeps admitting.
	let (db, alice, _bob) = guarded();
	let rql = "from app::nopol";
	assert_eq!(count_as(&db, alice, rql), Ok(0));
	db.admin("create table policy np on app::nopol { from: { filter { true } } }");
	assert_eq!(count_as(&db, alice, rql), Ok(2), "created");
	db.admin("alter table policy np disable");
	assert_eq!(count_as(&db, alice, rql), Ok(0), "disabled");
	db.admin("alter table policy np enable");
	assert_eq!(count_as(&db, alice, rql), Ok(2), "enabled");
	db.admin("drop table policy np");
	assert_eq!(count_as(&db, alice, rql), Ok(0), "dropped");
}

#[test]
fn a_namespace_policy_covers_its_own_tables_and_not_a_namespace_that_shares_the_prefix() {
	// Without the `::` boundary in the scope match, a policy on `app` would open `apple::t`.
	let (db, alice, _bob) = guarded();
	db.admin("create namespace apple");
	db.admin("create table apple::t { id: int32 }");
	db.admin("create namespace app::sub");
	db.admin("create table app::sub::t { id: int32 }");
	db.command("insert apple::t [{ id: 1 }]");
	db.command("insert app::sub::t [{ id: 1 }]");
	db.admin("create table policy app_all on app { from: { filter { true } } }");
	assert_eq!(count_as(&db, alice, "from app::nopol"), Ok(2));
	assert_eq!(count_as(&db, alice, "from app::sub::t"), Ok(1));
	assert_eq!(count_as(&db, alice, "from apple::t"), Ok(0));
	assert_eq!(count_as(&db, alice, "from app::t"), Ok(1), "the table policy still narrows inside the namespace");
}

#[test]
fn a_view_of_root_over_a_guarded_table_is_closed_until_it_has_its_own_policy() {
	// Without deny by default on views, a view root built over a guarded table hands every row to every reader.
	let (db, alice, bob) = guarded();
	db.admin("create transactional view app::tv { id: int32, owner: utf8, secret: utf8 } as { from app::t map { id, owner, secret } }");
	db.command("insert app::t [{ id: 5, owner: 'bob', secret: 'late' }]");
	assert_eq!(count_as(&db, IdentityId::root(), "from app::tv"), Ok(3), "control: the view holds every row");
	assert_eq!(count_as(&db, alice, "from app::tv"), Ok(0));
	db.admin("create view policy tv_owner on app::tv { from: { filter { owner == $identity.name } } }");
	assert_eq!(count_as(&db, alice, "from app::tv"), Ok(1));
	assert_eq!(count_as(&db, bob, "from app::tv"), Ok(2));
	db.admin("create session policy alice_admin { admin: { filter { $identity.name == 'alice' } } }");
	let own_view = admin_as(
		&db,
		alice,
		"create deferred view app::v { id: int32, secret: utf8 } as { from app::t map { id, secret } }",
	);
	assert!(own_view.contains("POLICY_006"), "alice cannot freeze her identity into a view: {own_view}");
}

#[test]
fn the_admin_session_ddl_and_built_in_procedures_are_closed_to_a_plain_identity() {
	// Without the session gate, any identity could run DDL, mint credentials or switch its own identity.
	let (db, alice, _bob) = guarded();
	for who in [alice, IdentityId::anonymous()] {
		for rql in [
			"create table app::x { id: int32 }",
			"create role r1",
			"from app::open",
			"create authentication for root { method: token; token: 'x' }",
		] {
			let outcome = admin_as(&db, who, rql);
			assert!(outcome.contains("SESSION_001"), "admin `{rql}`: {outcome}");
		}
		let ddl = command_as(&db, who, "create table app::x { id: int32 }");
		assert!(ddl.contains("ENG_009"), "DDL in a command: {ddl}");
		let inject = format!("call identity::inject(cast('{}', identityid))", IdentityId::root());
		for rql in ["call clock::set(1)", inject.as_str(), "call identity::set_attribute('alice', 'x', 1)"] {
			let outcome = command_as(&db, who, rql);
			assert!(outcome.contains("POLICY_002"), "`{rql}`: {outcome}");
		}
	}
	assert_eq!(count_as(&db, IdentityId::root(), "from system::roles"), Ok(0), "no role was created");
}

#[test]
fn a_role_dropped_with_grants_gives_nothing_back_when_re_created() {
	// Without removing the grants with the role, a new role of the same name hands the old members their rights.
	temp_dir(|dir| {
		let path = dir.join("db.sqlite");
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		db.admin("create user alice");
		db.admin("create role reader");
		db.admin("grant reader to alice");
		let alice = id_of(&db, "alice");
		assert!(query_as(&db, alice, "from $identity").contains("[reader]"));
		db.admin("drop role reader");
		assert!(query_as(&db, alice, "from $identity").contains("[]"), "the grant goes with the role");
		db.admin("create role reader");
		assert!(query_as(&db, alice, "from $identity").contains("[]"), "the new role has no member");
		db.stop();
		drop(db);
		let db = TestDb::builder().running_clock().sqlite_at(&path);
		assert!(query_as(&db, alice, "from $identity").contains("[]"), "no member after a restart either");
		Ok(())
	})
	.expect("temp dir");
}

#[test]
fn grants_revokes_and_policies_read_the_same_after_a_restart() {
	// Without the cache equal to the store, a revoke or a dropped policy comes back after a restart.
	temp_dir(|dir| {
		let path = dir.join("db.sqlite");
		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		db.admin("create namespace app");
		db.admin("create table app::t { id: int32, owner: utf8 }");
		db.admin("create table app::u { id: int32, owner: utf8 }");
		db.command("insert app::t [{ id: 1, owner: 'alice' }, { id: 2, owner: 'bob' }]");
		db.command("insert app::u [{ id: 1, owner: 'alice' }, { id: 2, owner: 'bob' }]");
		db.admin("create user alice");
		db.admin("create user bob");
		db.admin("create role reader");
		db.admin("create role writer");
		db.admin("grant reader to alice");
		db.admin("grant writer to alice");
		db.admin("grant reader to bob");
		db.admin("revoke writer from alice");
		db.admin("create table policy t_owner on app::t { from: { filter { owner == $identity.name } } }");
		db.admin("create table policy u_all on app::u { from: { filter { true } } }");
		db.admin("create table policy u_gone on app { from: { filter { true } } }");
		db.admin("drop table policy u_gone");
		db.admin("alter table policy u_all disable");
		db.admin("drop user bob");
		let alice = id_of(&db, "alice");
		let live = [
			query_as(&db, alice, "from $identity"),
			query_as(&db, alice, "from app::t"),
			query_as(&db, alice, "from app::u"),
			root_admin(&db, "from system::policies sort { id: asc }"),
			root_admin(&db, "from system::roles sort { id: asc }"),
			root_admin(&db, "from system::identities sort { name: asc }"),
		];
		assert!(live[0].contains("[reader]"), "alice holds reader only: {}", live[0]);
		assert_eq!(count_as(&db, alice, "from app::t"), Ok(1));
		assert_eq!(count_as(&db, alice, "from app::u"), Ok(0));
		db.stop();
		drop(db);
		let db = TestDb::builder().running_clock().sqlite_at(&path);
		let reopened = [
			query_as(&db, alice, "from $identity"),
			query_as(&db, alice, "from app::t"),
			query_as(&db, alice, "from app::u"),
			root_admin(&db, "from system::policies sort { id: asc }"),
			root_admin(&db, "from system::roles sort { id: asc }"),
			root_admin(&db, "from system::identities sort { name: asc }"),
		];
		assert_eq!(live, reopened);
		Ok(())
	})
	.expect("temp dir");
}

#[test]
fn a_dropped_identity_loses_its_sessions_and_keys_and_a_new_identity_of_that_name_gets_neither() {
	// Without dropping credentials with the identity, a re-created name inherits the old password and key.
	let mock = MockClock::from_millis(1_700_000_000_000);
	let db = TestDb::builder().mock_clock(mock.clone()).memory();
	db.admin("create authentication method password with { ttl: 60s }");
	db.admin("create authentication method token with { ttl: 60s }");
	db.admin("create user alice");
	db.admin("create service svc");
	db.admin("create authentication for alice { method: password; password: 'alice-pass' }");
	db.admin("create authentication for svc { method: token; token: 'svc-key' }");
	let auth = db.auth_service();
	let session = auth
		.authenticate("password", password_credentials("alice", "alice-pass"))
		.unwrap()
		.expect_authenticated()
		.1;
	assert!(auth.validate_token(&session).unwrap().is_some());
	assert!(auth.validate_token("svc-key").unwrap().is_some());
	let wrong = auth.authenticate("password", password_credentials("alice", "alice-pasS")).unwrap();
	assert!(format!("{wrong:?}").contains("invalid credentials"), "a near miss fails: {wrong:?}");
	mock.advance_secs(61);
	assert!(auth.validate_token(&session).unwrap().is_none(), "the session ends at its ttl");
	assert!(auth.validate_token("svc-key").unwrap().is_some(), "the key has no ttl");
	let session = auth
		.authenticate("password", password_credentials("alice", "alice-pass"))
		.unwrap()
		.expect_authenticated()
		.1;
	db.admin("drop user alice");
	db.admin("drop service svc");
	assert!(auth.validate_token(&session).unwrap().is_none(), "the session of a dropped user is dead");
	assert!(auth.validate_token("svc-key").unwrap().is_none(), "the key of a dropped service is dead");
	db.admin("create user alice");
	db.admin("create service svc");
	let again = auth.authenticate("password", password_credentials("alice", "alice-pass")).unwrap();
	assert!(format!("{again:?}").contains("invalid credentials"), "the new alice has no password: {again:?}");
	assert!(auth.validate_token(&session).unwrap().is_none());
	assert!(auth.validate_token("svc-key").unwrap().is_none());
}

#[test]
fn commands_and_admin_statements_of_root_and_plain_identities_are_rejected_once_shutting_down() {
	// Without the gate, a client write lands after the stop began and may miss the final flush.
	let (db, alice, _bob) = guarded();
	db.engine().set_shutting_down();
	for who in [IdentityId::root(), alice, IdentityId::anonymous()] {
		let command = command_as(&db, who, "insert app::open [{ id: 30, owner: 'late' }]");
		assert!(command.contains("TXN_014"), "command: {command}");
		let admin = admin_as(&db, who, "create table app::late { id: int32 }");
		assert!(admin.contains("TXN_014"), "admin: {admin}");
	}
	assert_eq!(count_as(&db, IdentityId::root(), "from app::open"), Ok(2), "reads still answer and no row landed");
}

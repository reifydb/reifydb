// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{Clock, MockClock, RuntimeConfig, embedded, testing::db::TestDb, value::value::identity::IdentityId};
use reifydb_test_harness::auth::{AuthResponseAssert, password_credentials};

fn create_db(mock: &MockClock) -> TestDb {
	let config = RuntimeConfig {
		clock: Clock::Mock(mock.clone()),
		..Default::default()
	};
	let db = TestDb::from(embedded::memory().with_runtime_config(config).build().unwrap());
	db.admin("CREATE AUTHENTICATION METHOD password WITH { ttl: 60s }");
	db.admin("CREATE USER alice");
	db.admin("CREATE AUTHENTICATION FOR alice { method: password; password: 'alice-pass' }");
	db
}

fn login(db: &TestDb) -> (IdentityId, String) {
	db.auth_service()
		.authenticate("password", password_credentials("alice", "alice-pass"))
		.unwrap()
		.expect_authenticated()
}

#[test]
fn a_token_is_found_by_its_value_after_login() {
	// Without the value row written on create the lookup misses and every fresh login reads as an unknown key.
	let mock = MockClock::from_millis(1_700_000_000_000);
	let mut db = create_db(&mock);
	let (identity, token) = login(&db);

	let found = db.auth_service().validate_token(&token).unwrap().expect("a fresh token must validate");

	assert_eq!(found.token, token);
	assert_eq!(found.identity, identity);
	db.stop();
}

#[test]
fn an_unknown_value_is_none_not_an_error() {
	// A made-up key must read as an ordinary miss so the gate answers 401, never 500.
	let mock = MockClock::from_millis(1_700_000_000_000);
	let mut db = create_db(&mock);
	login(&db);

	assert_eq!(db.auth_service().validate_token("rptr_doesnotexist").unwrap(), None);
	db.stop();
}

#[test]
fn a_revoked_token_is_gone_together_with_its_value_row() {
	// A value row left behind after revoke points at a missing token and turns the next lookup into an error.
	let mock = MockClock::from_millis(1_700_000_000_000);
	let mut db = create_db(&mock);
	let (_, token) = login(&db);

	assert!(db.auth_service().revoke_token(&token).unwrap());

	assert_eq!(db.auth_service().validate_token(&token).unwrap(), None);
	db.stop();
}

#[test]
fn revoke_all_removes_every_value_row_of_the_identity() {
	// The identity sweep must drop each value row too, otherwise every swept key errors instead of missing.
	let mock = MockClock::from_millis(1_700_000_000_000);
	let mut db = create_db(&mock);
	let (identity, first) = login(&db);
	let (_, second) = login(&db);

	db.auth_service().revoke_all(identity).unwrap();

	assert_eq!(db.auth_service().validate_token(&first).unwrap(), None);
	assert_eq!(db.auth_service().validate_token(&second).unwrap(), None);
	db.stop();
}

#[test]
fn expired_cleanup_removes_the_value_row_too() {
	// The expiry sweep must drop each value row too, otherwise a cleaned-up key errors instead of missing.
	let mock = MockClock::from_millis(1_700_000_000_000);
	let mut db = create_db(&mock);
	let (_, token) = login(&db);
	mock.advance_secs(61);

	db.auth_service().cleanup_expired().unwrap();

	assert_eq!(db.auth_service().validate_token(&token).unwrap(), None);
	db.stop();
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::{datetime::DateTime, identity::IdentityKind};

use crate::CatalogStore;

fn test_clock_and_rng() -> (MockClock, Clock, Rng) {
	let mock = MockClock::from_millis(1000);
	let clock = Clock::Mock(mock.clone());
	let rng = Rng::seeded(42);
	(mock, clock, rng)
}

#[test]
fn test_drop_identity() {
	let mut txn = create_test_admin_transaction();
	let (_, clock, rng) = test_clock_and_rng();
	let identity = CatalogStore::create_identity(&mut txn, "alice", IdentityKind::User, &clock, &rng).unwrap();
	CatalogStore::drop_identity(&mut txn, identity.id).unwrap();
	let found = CatalogStore::find_identity_by_name(&mut Transaction::Admin(&mut txn), "alice").unwrap();
	assert!(found.is_none());
}

#[test]
fn test_drop_identity_revokes_only_its_tokens() {
	let mut txn = create_test_admin_transaction();
	let (_, clock, rng) = test_clock_and_rng();
	let alice = CatalogStore::create_identity(&mut txn, "alice", IdentityKind::User, &clock, &rng).unwrap();
	let bob = CatalogStore::create_identity(&mut txn, "bob", IdentityKind::User, &clock, &rng).unwrap();
	let created_at = DateTime::from_millis(1000);
	CatalogStore::create_token(&mut txn, "alice-token", alice.id, None, created_at).unwrap();
	CatalogStore::create_token(&mut txn, "bob-token", bob.id, None, created_at).unwrap();

	CatalogStore::drop_identity(&mut txn, alice.id).unwrap();

	let mut rx = Transaction::Admin(&mut txn);
	assert!(CatalogStore::find_token_by_value(&mut rx, "alice-token").unwrap().is_none());
	let survivor = CatalogStore::find_token_by_value(&mut rx, "bob-token").unwrap().expect("bob keeps the token");
	assert_eq!(survivor.identity, bob.id);
}

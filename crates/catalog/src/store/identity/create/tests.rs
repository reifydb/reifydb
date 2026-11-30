// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_value::value::identity::IdentityKind;

use crate::CatalogStore;

fn test_clock_and_rng() -> (MockClock, Clock, Rng) {
	let mock = MockClock::from_millis(1000);
	let clock = Clock::Mock(mock.clone());
	let rng = Rng::seeded(42);
	(mock, clock, rng)
}

#[test]
fn test_create_identity() {
	let mut txn = create_test_admin_transaction();
	let (_, clock, rng) = test_clock_and_rng();
	let identity = CatalogStore::create_identity(&mut txn, "alice", IdentityKind::User, &clock, &rng).unwrap();
	assert_eq!(identity.name, "alice");
	assert!(identity.enabled);
}

#[test]
fn test_create_identity_duplicate() {
	let mut txn = create_test_admin_transaction();
	let (_, clock, rng) = test_clock_and_rng();
	CatalogStore::create_identity(&mut txn, "alice", IdentityKind::User, &clock, &rng).unwrap();
	let err = CatalogStore::create_identity(&mut txn, "alice", IdentityKind::User, &clock, &rng).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_040");
}

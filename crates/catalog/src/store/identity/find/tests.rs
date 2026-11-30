// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::value::identity::IdentityKind;

use crate::CatalogStore;

fn test_clock_and_rng() -> (MockClock, Clock, Rng) {
	let mock = MockClock::from_millis(1000);
	let clock = Clock::Mock(mock.clone());
	let rng = Rng::seeded(42);
	(mock, clock, rng)
}

#[test]
fn test_find_identity_by_name() {
	let mut txn = create_test_admin_transaction();
	let (_, clock, rng) = test_clock_and_rng();
	CatalogStore::create_identity(&mut txn, "alice", IdentityKind::User, &clock, &rng).unwrap();
	let found = CatalogStore::find_identity_by_name(&mut Transaction::Admin(&mut txn), "alice").unwrap();
	assert!(found.is_some());
	assert_eq!(found.unwrap().name, "alice");
}

#[test]
fn test_find_identity_by_name_not_found() {
	let mut txn = create_test_admin_transaction();
	let found = CatalogStore::find_identity_by_name(&mut Transaction::Admin(&mut txn), "nonexistent").unwrap();
	assert!(found.is_none());
}

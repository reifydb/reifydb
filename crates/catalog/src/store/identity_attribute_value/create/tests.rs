// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_value::value::{Value, identity::IdentityKind, value_type::ValueType};

use crate::CatalogStore;

fn test_clock_and_rng() -> (MockClock, Clock, Rng) {
	let mock = MockClock::from_millis(1000);
	let clock = Clock::Mock(mock.clone());
	let rng = Rng::seeded(42);
	(mock, clock, rng)
}

#[test]
fn test_set_identity_attribute_value() {
	let mut txn = create_test_admin_transaction();
	let (_, clock, rng) = test_clock_and_rng();
	let identity = CatalogStore::create_identity(&mut txn, "alice", IdentityKind::User, &clock, &rng).unwrap();
	let attribute = CatalogStore::create_identity_attribute(&mut txn, "org_id", ValueType::Utf8).unwrap();
	let value = CatalogStore::set_identity_attribute_value(
		&mut txn,
		identity.id,
		attribute.id,
		Value::Utf8("acme".to_string()),
	)
	.unwrap();
	assert_eq!(value.identity, identity.id);
	assert_eq!(value.attribute, attribute.id);
	assert_eq!(value.value, Value::Utf8("acme".to_string()));
}

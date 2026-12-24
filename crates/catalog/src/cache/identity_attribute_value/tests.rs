// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{common::CommitVersion, interface::catalog::identity::IdentityAttributeValue};
use reifydb_value::value::{Value, identity::IdentityId};

use crate::cache::CatalogCache;

fn value(identity: IdentityId, attribute: u64, value: &str) -> IdentityAttributeValue {
	IdentityAttributeValue {
		identity,
		attribute,
		value: Value::Utf8(value.to_string()),
	}
}

#[test]
fn test_set_and_find_at_version() {
	let cache = CatalogCache::new();
	let alice = IdentityId::root();
	cache.set_identity_attribute_value(alice, 1, CommitVersion(5), Some(value(alice, 1, "acme")));

	assert!(cache.find_identity_attribute_values_at(alice, CommitVersion(4)).is_empty());
	let values = cache.find_identity_attribute_values_at(alice, CommitVersion(5));
	assert_eq!(values.len(), 1);
	assert_eq!(values[0].attribute, 1);
	assert_eq!(values[0].value, Value::Utf8("acme".to_string()));
}

#[test]
fn test_find_values_scoped_to_identity() {
	let cache = CatalogCache::new();
	let alice = IdentityId::root();
	let bob = IdentityId::system();
	cache.set_identity_attribute_value(alice, 1, CommitVersion(5), Some(value(alice, 1, "acme")));
	cache.set_identity_attribute_value(alice, 2, CommitVersion(5), Some(value(alice, 2, "pro")));
	cache.set_identity_attribute_value(bob, 1, CommitVersion(5), Some(value(bob, 1, "globex")));

	let values = cache.find_identity_attribute_values_at(alice, CommitVersion(5));
	assert_eq!(values.len(), 2);
	assert!(values.iter().all(|v| v.identity == alice));
}

#[test]
fn test_remove_hides_from_later_versions() {
	let cache = CatalogCache::new();
	let alice = IdentityId::root();
	cache.set_identity_attribute_value(alice, 1, CommitVersion(5), Some(value(alice, 1, "acme")));
	cache.set_identity_attribute_value(alice, 1, CommitVersion(8), None);

	assert_eq!(cache.find_identity_attribute_values_at(alice, CommitVersion(7)).len(), 1);
	assert!(cache.find_identity_attribute_values_at(alice, CommitVersion(8)).is_empty());
}

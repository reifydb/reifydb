// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{common::CommitVersion, interface::catalog::identity::IdentityAttribute};
use reifydb_value::value::value_type::ValueType;

use crate::cache::CatalogCache;

fn attribute(id: u64, name: &str) -> IdentityAttribute {
	IdentityAttribute {
		id,
		name: name.to_string(),
		value_type: ValueType::Utf8,
	}
}

#[test]
fn test_set_and_find_at_version() {
	let cache = CatalogCache::new();
	cache.set_identity_attribute(1, CommitVersion(5), Some(attribute(1, "org_id")));

	assert!(cache.find_identity_attribute_at(1, CommitVersion(4)).is_none());
	assert_eq!(cache.find_identity_attribute_at(1, CommitVersion(5)).unwrap().name, "org_id");
	assert_eq!(cache.find_identity_attribute_at(1, CommitVersion(9)).unwrap().name, "org_id");
}

#[test]
fn test_find_by_name_at() {
	let cache = CatalogCache::new();
	cache.set_identity_attribute(1, CommitVersion(5), Some(attribute(1, "org_id")));

	assert!(cache.find_identity_attribute_by_name_at("org_id", CommitVersion(4)).is_none());
	assert_eq!(cache.find_identity_attribute_by_name_at("org_id", CommitVersion(5)).unwrap().id, 1);
	assert!(cache.find_identity_attribute_by_name_at("tier", CommitVersion(5)).is_none());
}

#[test]
fn test_remove_hides_from_later_versions() {
	let cache = CatalogCache::new();
	cache.set_identity_attribute(1, CommitVersion(5), Some(attribute(1, "org_id")));
	cache.set_identity_attribute(1, CommitVersion(8), None);

	assert!(cache.find_identity_attribute_at(1, CommitVersion(7)).is_some());
	assert!(cache.find_identity_attribute_at(1, CommitVersion(8)).is_none());
}

#[test]
fn test_list_all_at_version() {
	let cache = CatalogCache::new();
	cache.set_identity_attribute(1, CommitVersion(5), Some(attribute(1, "org_id")));
	cache.set_identity_attribute(2, CommitVersion(7), Some(attribute(2, "tier")));

	assert_eq!(cache.list_all_identity_attributes_at(CommitVersion(5)).len(), 1);
	assert_eq!(cache.list_all_identity_attributes_at(CommitVersion(7)).len(), 2);
}

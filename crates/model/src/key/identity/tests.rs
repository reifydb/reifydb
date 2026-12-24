// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::RangeBounds;

use reifydb_value::value::{identity::IdentityId, uuid::Uuid7};
use uuid::Uuid;

use super::*;

fn identity(byte: u8) -> IdentityId {
	IdentityId::from(Uuid7::from(Uuid::from_bytes([byte; 16])))
}

#[test]
fn identity_scan_holds_every_attribute_of_that_identity() {
	let alice = identity(1);
	let range = IdentityAttributeValueKey::identity_scan(alice).encode();

	for attribute in [0u64, 1, 2, u64::MAX] {
		let key = IdentityAttributeValueKey::encoded(alice, attribute);
		assert!(range.contains(&key), "attribute {attribute} must fall inside the identity scan");
	}
}

#[test]
fn identity_attribute_value_key_identity_scan_excludes_a_neighbouring_identity() {
	let range = IdentityAttributeValueKey::identity_scan(identity(1)).encode();
	let other = IdentityAttributeValueKey::encoded(identity(2), 1);

	assert!(!range.contains(&other), "a different identity must stay outside the scan");
}

#[test]
fn identity_scan_holds_every_role_of_that_identity() {
	let alice = identity(1);
	let range = GrantedRoleKey::identity_scan(alice).encode();

	for role in [0u64, 1, 2, u64::MAX] {
		let key = GrantedRoleKey::encoded(alice, role);
		assert!(range.contains(&key), "role {role} must fall inside the identity scan");
	}
}

#[test]
fn granted_role_key_identity_scan_excludes_a_neighbouring_identity() {
	let range = GrantedRoleKey::identity_scan(identity(1)).encode();

	assert!(!range.contains(&GrantedRoleKey::encoded(identity(2), 1)));
}

#[test]
fn policy_scan_holds_every_op_index_of_that_policy() {
	let range = PolicyOpKey::policy_scan(7).encode();

	for op_index in [0u64, 1, 2, u64::MAX] {
		let key = PolicyOpKey::encoded(7, op_index);
		assert!(range.contains(&key), "op index {op_index} must fall inside the policy scan");
	}
}

#[test]
fn policy_scan_excludes_a_neighbouring_policy() {
	let range = PolicyOpKey::policy_scan(7).encode();

	assert!(!range.contains(&PolicyOpKey::encoded(6, 1)));
	assert!(!range.contains(&PolicyOpKey::encoded(8, 1)));
}

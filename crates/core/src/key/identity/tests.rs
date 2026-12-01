// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::serializer::KeySerializer;
use reifydb_value::value::uuid::Uuid7;
use uuid::Uuid;

use super::*;

fn identity_key_legacy_encode(key: &IdentityKey) -> EncodedKey {
	let mut serializer = KeySerializer::with_capacity(17);
	serializer.extend_u8(KeyTag::Identity as u8).extend_identity_id(&key.identity);
	serializer.to_encoded_key()
}

#[test]
fn identity_key_matches_the_flat_key_encoding() {
	for byte in [0u8, 1, 2] {
		let identity = IdentityId::from(Uuid7::from(Uuid::from_bytes([byte; 16])));
		let key = IdentityKey::new(identity);
		assert_eq!(identity_key_legacy_encode(&key).as_slice(), key.encode().as_slice());
	}
}

fn identity_attribute_key_legacy_encode(key: &IdentityAttributeKey) -> EncodedKey {
	let mut serializer = KeySerializer::with_capacity(9);
	serializer.extend_u8(KeyTag::IdentityAttribute as u8).extend_u64(key.attribute);
	serializer.to_encoded_key()
}

#[test]
fn identity_attribute_key_matches_the_flat_key_encoding() {
	for attribute in [0u64, 1, 42, u64::MAX] {
		let key = IdentityAttributeKey::new(attribute);
		assert_eq!(identity_attribute_key_legacy_encode(&key).as_slice(), key.encode().as_slice());
	}
}

fn identity_attribute_value_key_legacy_encode(key: &IdentityAttributeValueKey) -> EncodedKey {
	let mut serializer = KeySerializer::with_capacity(25);
	serializer
		.extend_u8(KeyTag::IdentityAttributeValue as u8)
		.extend_identity_id(&key.identity)
		.extend_u64(key.attribute);
	serializer.to_encoded_key()
}

#[test]
fn identity_attribute_value_key_matches_the_flat_key_encoding() {
	for byte in [0u8, 1, 2] {
		let identity = IdentityId::from(Uuid7::from(Uuid::from_bytes([byte; 16])));
		for attribute in [0u64, 1, u64::MAX] {
			let key = IdentityAttributeValueKey::new(identity, attribute);
			assert_eq!(
				identity_attribute_value_key_legacy_encode(&key).as_slice(),
				key.encode().as_slice()
			);
		}
	}
}

use std::ops::RangeBounds;

use reifydb_value::value::identity::IdentityId;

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

fn authentication_key_legacy_encode(key: &AuthenticationKey) -> EncodedKey {
	let mut serializer = KeySerializer::with_capacity(9);
	serializer.extend_u8(KeyTag::Authentication as u8).extend_u64(key.authentication);
	serializer.to_encoded_key()
}

#[test]
fn authentication_key_matches_the_flat_key_encoding() {
	for authentication in [0u64, 1, 42, u64::MAX] {
		let key = AuthenticationKey::new(authentication);
		assert_eq!(authentication_key_legacy_encode(&key).as_slice(), key.encode().as_slice());
	}
}

fn authentication_method_key_legacy_encode(key: &AuthenticationMethodKey) -> EncodedKey {
	let mut serializer = KeySerializer::with_capacity(9);
	serializer.extend_u8(KeyTag::AuthenticationMethod as u8).extend_u64(key.method);
	serializer.to_encoded_key()
}

#[test]
fn authentication_method_key_matches_the_flat_key_encoding() {
	for method in [0u64, 1, 42, u64::MAX] {
		let key = AuthenticationMethodKey::new(method);
		assert_eq!(authentication_method_key_legacy_encode(&key).as_slice(), key.encode().as_slice());
	}
}

fn token_key_legacy_encode(key: &TokenKey) -> EncodedKey {
	let mut serializer = KeySerializer::with_capacity(9);
	serializer.extend_u8(KeyTag::Token as u8).extend_u64(key.token);
	serializer.to_encoded_key()
}

#[test]
fn token_key_matches_the_flat_key_encoding() {
	for token in [0u64, 1, 42, u64::MAX] {
		let key = TokenKey::new(token);
		assert_eq!(token_key_legacy_encode(&key).as_slice(), key.encode().as_slice());
	}
}

fn role_key_legacy_encode(key: &RoleKey) -> EncodedKey {
	let mut serializer = KeySerializer::with_capacity(9);
	serializer.extend_u8(KeyTag::Role as u8).extend_u64(key.role);
	serializer.to_encoded_key()
}

#[test]
fn role_key_matches_the_flat_key_encoding() {
	for role in [0u64, 1, 42, u64::MAX] {
		let key = RoleKey::new(role);
		assert_eq!(role_key_legacy_encode(&key).as_slice(), key.encode().as_slice());
	}
}

fn granted_role_key_legacy_encode(key: &GrantedRoleKey) -> EncodedKey {
	let mut serializer = KeySerializer::with_capacity(25);
	serializer.extend_u8(KeyTag::GrantedRole as u8).extend_identity_id(&key.identity).extend_u64(key.role);
	serializer.to_encoded_key()
}

#[test]
fn granted_role_key_matches_the_flat_key_encoding() {
	for byte in [0u8, 1, 2] {
		let identity = IdentityId::from(Uuid7::from(Uuid::from_bytes([byte; 16])));
		for role in [0u64, 1, u64::MAX] {
			let key = GrantedRoleKey::new(identity, role);
			assert_eq!(granted_role_key_legacy_encode(&key).as_slice(), key.encode().as_slice());
		}
	}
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

fn policy_key_legacy_encode(key: &PolicyKey) -> EncodedKey {
	let mut serializer = KeySerializer::with_capacity(9);
	serializer.extend_u8(KeyTag::Policy as u8).extend_u64(key.policy);
	serializer.to_encoded_key()
}

#[test]
fn policy_key_matches_the_flat_key_encoding() {
	for policy in [0u64, 1, 42, u64::MAX] {
		let key = PolicyKey::new(policy);
		assert_eq!(policy_key_legacy_encode(&key).as_slice(), key.encode().as_slice());
	}
}

fn policy_op_key_legacy_encode(key: &PolicyOpKey) -> EncodedKey {
	let mut serializer = KeySerializer::with_capacity(17);
	serializer.extend_u8(KeyTag::PolicyOp as u8).extend_u64(key.policy).extend_u64(key.op_index);
	serializer.to_encoded_key()
}

#[test]
fn policy_op_key_matches_the_flat_key_encoding() {
	for policy in [0u64, 1, u64::MAX] {
		for op_index in [0u64, 1, u64::MAX] {
			let key = PolicyOpKey::new(policy, op_index);
			assert_eq!(policy_op_key_legacy_encode(&key).as_slice(), key.encode().as_slice());
		}
	}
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

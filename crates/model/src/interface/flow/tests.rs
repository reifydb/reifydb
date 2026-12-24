// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::OperatorCapability;

#[test]
fn every_capability_bit_is_distinct() {
	for (i, a) in OperatorCapability::ALL.iter().enumerate() {
		for b in &OperatorCapability::ALL[i + 1..] {
			assert_ne!(a.bit(), b.bit(), "{a:?} collides with {b:?}");
		}
	}
}

#[test]
fn every_declared_capability_is_reachable_through_all() {
	for capability in [
		OperatorCapability::Insert,
		OperatorCapability::Update,
		OperatorCapability::Delete,
		OperatorCapability::Expire,
	] {
		match capability {
			OperatorCapability::Insert
			| OperatorCapability::Update
			| OperatorCapability::Delete
			| OperatorCapability::Expire => {}
		}
		assert!(
			OperatorCapability::ALL.contains(&capability),
			"{capability:?} is missing from ALL, so a plugin that declares it is refused"
		);
	}
}

#[test]
fn expire_is_reachable_through_all_but_never_through_standard() {
	assert!(!OperatorCapability::STANDARD.contains(&OperatorCapability::Expire));
	assert!(OperatorCapability::ALL.contains(&OperatorCapability::Expire));
}

#[test]
fn expire_does_not_claim_the_removed_capability_bit() {
	assert_ne!(OperatorCapability::Expire.bit(), 1 << 4);
}

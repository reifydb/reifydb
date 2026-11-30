// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{OperatorCapability, from_bitmask, to_bitmask};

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
			"{capability:?} is missing from ALL, so from_bitmask silently drops it"
		);
		assert!(
			from_bitmask(to_bitmask(&[capability])).contains(&capability),
			"{capability:?} does not survive a bitmask round trip"
		);
	}
}

#[test]
fn presets_survive_a_bitmask_round_trip() {
	let restored = from_bitmask(to_bitmask(OperatorCapability::STANDARD));
	assert!(restored.contains(&OperatorCapability::Insert));
	assert!(restored.contains(&OperatorCapability::Update));
	assert!(restored.contains(&OperatorCapability::Delete));
}

#[test]
fn expire_is_reachable_through_all_but_never_through_standard() {
	assert!(!OperatorCapability::STANDARD.contains(&OperatorCapability::Expire));
	assert!(OperatorCapability::ALL.contains(&OperatorCapability::Expire));
	assert!(from_bitmask(to_bitmask(&[OperatorCapability::Expire])).contains(&OperatorCapability::Expire));
}

#[test]
fn expire_does_not_claim_the_removed_capability_bit() {
	assert_ne!(OperatorCapability::Expire.bit(), 1 << 4);
	assert!(!from_bitmask(1 << 4).contains(&OperatorCapability::Expire));
}

#[test]
fn an_unknown_descriptor_bit_is_dropped_rather_than_misread() {
	let stale = to_bitmask(OperatorCapability::STANDARD) | (1 << 4);
	let restored = from_bitmask(stale);
	assert_eq!(restored, OperatorCapability::STANDARD.to_vec());
}

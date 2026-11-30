// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::{from_bytes, to_allocvec};
use serde_json::{from_str, to_string};

use super::*;
use crate::clock::testing::{TestClock, TestRng};

fn test_clock_and_rng() -> (TestClock, TestClock, TestRng) {
	let clock = TestClock::from_millis(1000);
	(clock.clone(), clock, TestRng)
}

#[test]
fn test_identity_id_creation() {
	let (_, clock, rng) = test_clock_and_rng();
	let id = IdentityId::generate(&clock, &rng);
	assert_ne!(id, IdentityId::default());
}

#[test]
fn test_identity_id_from_uuid7() {
	let (_, clock, rng) = test_clock_and_rng();
	let uuid = Uuid7::generate(&clock, &rng);
	let id = IdentityId::from(uuid);
	assert_eq!(id.value(), uuid);
}

#[test]
fn test_identity_id_display() {
	let (_, clock, rng) = test_clock_and_rng();
	let id = IdentityId::generate(&clock, &rng);
	let display = format!("{}", id);
	assert!(!display.is_empty());
}

#[test]
fn test_identity_id_equality() {
	let (_, clock, rng) = test_clock_and_rng();
	let uuid = Uuid7::generate(&clock, &rng);
	let id1 = IdentityId::from(uuid);
	let id2 = IdentityId::from(uuid);
	assert_eq!(id1, id2);
}

#[test]
fn test_identity_id_postcard_roundtrip() {
	let (_, clock, rng) = test_clock_and_rng();
	let id = IdentityId::generate(&clock, &rng);
	let bytes = to_allocvec(&id).expect("postcard serialize");
	let decoded: IdentityId = from_bytes(&bytes).expect("postcard deserialize");
	assert_eq!(id, decoded);
}

#[test]
fn test_identity_id_postcard_roundtrip_root() {
	let id = IdentityId::root();
	let bytes = to_allocvec(&id).expect("postcard serialize root");
	let decoded: IdentityId = from_bytes(&bytes).expect("postcard deserialize root");
	assert_eq!(id, decoded);
}

#[test]
fn test_identity_id_json_roundtrip() {
	let (_, clock, rng) = test_clock_and_rng();
	let id = IdentityId::generate(&clock, &rng);
	let s = to_string(&id).expect("json serialize");
	let decoded: IdentityId = from_str(&s).expect("json deserialize");
	assert_eq!(id, decoded);
}

#[test]
fn test_sentinel_kind_covers_all_three_sentinels() {
	assert_eq!(IdentityId::root().sentinel_kind(), Some(IdentityKind::Root));
	assert_eq!(IdentityId::system().sentinel_kind(), Some(IdentityKind::System));
	assert_eq!(IdentityId::anonymous().sentinel_kind(), Some(IdentityKind::Anonymous));
}

#[test]
fn test_sentinel_kind_is_none_for_a_regular_identity() {
	let (_, clock, rng) = test_clock_and_rng();
	assert_eq!(IdentityId::generate(&clock, &rng).sentinel_kind(), None);
}

#[test]
fn test_default_identity_id_is_not_anonymous() {
	assert_ne!(IdentityId::default(), IdentityId::anonymous());
	assert_eq!(IdentityId::default().sentinel_kind(), None);
}

#[test]
fn test_is_privileged_is_root_and_system_only() {
	assert!(IdentityId::root().is_privileged());
	assert!(IdentityId::system().is_privileged());
	assert!(!IdentityId::anonymous().is_privileged());
	let (_, clock, rng) = test_clock_and_rng();
	assert!(!IdentityId::generate(&clock, &rng).is_privileged());
}

#[test]
fn test_identity_kind_u8_roundtrip() {
	for kind in [
		IdentityKind::User,
		IdentityKind::Service,
		IdentityKind::Root,
		IdentityKind::System,
		IdentityKind::Anonymous,
		IdentityKind::Guest,
	] {
		assert_eq!(IdentityKind::from_u8(kind.to_u8()), kind);
	}
}

#[test]
fn test_identity_kind_discriminants_are_stable() {
	assert_eq!(IdentityKind::User.to_u8(), 0);
	assert_eq!(IdentityKind::Service.to_u8(), 1);
	assert_eq!(IdentityKind::Root.to_u8(), 2);
	assert_eq!(IdentityKind::System.to_u8(), 3);
	assert_eq!(IdentityKind::Anonymous.to_u8(), 4);
	assert_eq!(IdentityKind::Guest.to_u8(), 5);
}

#[test]
fn test_identity_kind_names_are_distinct() {
	let names = [
		IdentityKind::User.as_str(),
		IdentityKind::Service.as_str(),
		IdentityKind::Root.as_str(),
		IdentityKind::System.as_str(),
		IdentityKind::Anonymous.as_str(),
		IdentityKind::Guest.as_str(),
	];
	for (i, a) in names.iter().enumerate() {
		for b in &names[i + 1..] {
			assert_ne!(a, b);
		}
	}
	assert_eq!(IdentityKind::Guest.as_str(), "guest");
}

#[test]
fn test_identity_kind_user_is_zero() {
	assert_eq!(IdentityKind::User.to_u8(), 0);
}

#[test]
fn test_identity_kind_from_unknown_u8_falls_back_to_user() {
	let kind = IdentityKind::from_u8(200);
	assert_eq!(kind, IdentityKind::User);
	assert!(!kind.is_builtin());
}

#[test]
fn test_is_builtin_matches_the_unstorable_kinds() {
	assert!(IdentityKind::Root.is_builtin());
	assert!(IdentityKind::System.is_builtin());
	assert!(IdentityKind::Anonymous.is_builtin());
	assert!(!IdentityKind::User.is_builtin());
	assert!(!IdentityKind::Service.is_builtin());

	assert!(!IdentityKind::Guest.is_builtin());
}

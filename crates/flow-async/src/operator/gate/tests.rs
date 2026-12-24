// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKeyRange;
use reifydb_model::key::operator::state::{
	GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, group_key::IntoGroupStateKey,
	range::group_inner_range,
};
use reifydb_value::{util::hash::Hash128, value::row_number::RowNumber};

use super::VisibilityKey;

#[test]
fn a_visibility_key_lives_in_the_root_group_in_its_own_keyspace() {
	let key = (&VisibilityKey(RowNumber(42))).into_group_state_key();

	let (group, keyspace, suffix) = OperatorStateKey::decode_inner(key.as_bytes())
		.expect("a visibility marker must decode as a structured operator-state key");
	assert_eq!(group, GroupId::ROOT, "gate visibility must not live inside a forgettable group");
	assert_eq!(keyspace, KeyspaceId::GATE_VISIBILITY);
	assert_eq!(suffix, 42u64.to_be_bytes().to_vec());
}

fn falls_inside(key: &GroupStateKey, range: &EncodedKeyRange) -> bool {
	let after_start = match &range.start {
		Bound::Included(s) => key.as_bytes() >= s.as_bytes(),
		Bound::Excluded(s) => key.as_bytes() > s.as_bytes(),
		Bound::Unbounded => true,
	};
	let before_end = match &range.end {
		Bound::Included(e) => key.as_bytes() <= e.as_bytes(),
		Bound::Excluded(e) => key.as_bytes() < e.as_bytes(),
		Bound::Unbounded => true,
	};
	after_start && before_end
}

#[test]
fn a_visibility_key_sits_outside_every_forgettable_groups_range() {
	let key = (&VisibilityKey(RowNumber(42))).into_group_state_key();

	for exponent in 0..128u32 {
		for hash in [1u128 << exponent, (1u128 << exponent).wrapping_sub(1), !(1u128 << exponent)] {
			let group = GroupId::hashed(Hash128(hash));
			assert!(
				!falls_inside(&key, &group_inner_range(group)),
				"a visibility marker must not fall inside the range of group {group}"
			);
		}
	}
}

#[test]
fn a_visibility_key_sits_outside_every_window_groups_range() {
	let key = (&VisibilityKey(RowNumber(42))).into_group_state_key();

	for exponent in 0..64u32 {
		let window_id = 1u64 << exponent;
		for partition in [Hash128(0), Hash128(1), Hash128(u128::MAX)] {
			let group = GroupId::window(partition, window_id);
			assert!(
				!falls_inside(&key, &group_inner_range(group)),
				"a visibility marker must not fall inside the range of group {group}"
			);
		}
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKeyRange;
use reifydb_model::key::operator::state::{
	OperatorStateKey, group::GroupId, group_key::IntoGroupStateKey, range::group_data_inner_range,
};
use reifydb_value::{util::hash::Hash128, value::row_number::RowNumber};

use super::{RowIndexKey, SessionKey};

fn group_id() -> GroupId {
	GroupId::hashed(Hash128(42))
}

fn contains(range: &EncodedKeyRange, key: &[u8]) -> bool {
	let above = match &range.start {
		Bound::Included(bound) => key >= bound.as_slice(),
		Bound::Excluded(bound) => key > bound.as_slice(),
		Bound::Unbounded => true,
	};
	let below = match &range.end {
		Bound::Included(bound) => key <= bound.as_slice(),
		Bound::Excluded(bound) => key < bound.as_slice(),
		Bound::Unbounded => true,
	};
	above && below
}

#[test]
fn partition_scoped_meta_lands_inside_the_group_the_substrate_forgets() {
	let range = group_data_inner_range(group_id());
	for key in [
		(&SessionKey(group_id())).into_group_state_key(),
		(&RowIndexKey(group_id(), RowNumber(7))).into_group_state_key(),
	] {
		let (group, keyspace, _) =
			OperatorStateKey::decode_inner(key.as_bytes()).expect("meta keys are structured");
		assert_eq!(group, group_id(), "partition-scoped meta escaped its group");
		assert!(keyspace.is_data(), "{keyspace:?} must be a data keyspace to be forgotten by phase 1");
		assert!(contains(&range, key.as_bytes()), "{keyspace:?} landed outside the group data range");
	}
}

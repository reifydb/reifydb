// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::{key::encoded::EncodedKeyRange, row::pod::EncodedPodRow};
use reifydb_core::interface::store::{MultiVersionRow, WalkStep};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::{
		any::TaggedKey,
		operator::state::{
			GroupStateKey, KeyspaceId, OperatorStateKey,
			group::GroupId,
			group_key::GroupStateRange,
			range::{inner_range, unmanaged_key},
		},
	},
};
use reifydb_transaction_api::multi::RangeScope;
use reifydb_value::error::ValueError;

use crate::transaction::FlowTransaction;

pub fn whole_keyspace(group: GroupId, keyspace: KeyspaceId) -> GroupStateRange {
	GroupStateRange::Keyspace {
		group,
		keyspace,
		start: Bound::Unbounded,
		end: Bound::Unbounded,
	}
}

pub fn inner_bytes(range: GroupStateRange) -> EncodedKeyRange {
	inner_range(&range.for_operator(OperatorId(0))).expect("a group state range addresses operator state").1
}

pub fn scan_operator(txn: &mut impl FlowTransaction, operator: OperatorId) -> Vec<MultiVersionRow<TaggedKey>> {
	txn.range(OperatorStateKey::node_range(operator), RangeScope::All, WalkStep::of(1024))
		.collect::<Result<Vec<_>, ValueError>>()
		.unwrap()
}

pub fn test_row() -> EncodedPodRow {
	EncodedPodRow::new(&[1, 2, 3, 4, 5])
}

pub fn test_key(suffix: &str) -> GroupStateKey {
	unmanaged_key(format!("test_{}", suffix).as_bytes())
		.expect("a fixture name must fit the keyspace's id width")
		.into()
}

pub fn assert_row_eq(actual: &EncodedPodRow, expected: &EncodedPodRow) {
	assert_eq!(actual, expected, "Rows do not match");
}

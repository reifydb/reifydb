// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow},
};
use reifydb_core::interface::store::RowLimit;
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{
		GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, group_key::GroupStateRange,
	},
};
use reifydb_value::util::hash::Hash128;

use super::ephemeral_state_page;

const OPERATOR: OperatorId = OperatorId(7);
const NEIGHBOUR: OperatorId = OperatorId(8);

fn group(id: u128) -> GroupId {
	GroupId::hashed(Hash128(id))
}

fn stored(operator: OperatorId, group: GroupId, suffix: u64) -> (EncodedKey, EncodedBytes) {
	let key = OperatorStateKey::encoded(operator, group, KeyspaceId::JOIN_LEFT, suffix.to_be_bytes());
	(key, EncodedPodRow::new(&suffix.to_be_bytes()).into_bytes())
}

#[test]
fn an_ephemeral_state_page_answers_in_key_order_cuts_at_its_limit_and_reports_more() {
	let mut state: HashMap<EncodedKey, EncodedBytes> = HashMap::new();
	for suffix in [4u64, 1, 5, 3, 2] {
		state.extend([stored(OPERATOR, group(1), suffix)]);
	}
	state.extend([stored(NEIGHBOUR, group(1), 1), stored(OPERATOR, group(2), 1)]);
	let mut expected: Vec<GroupStateKey> = (1..=5u64)
		.map(|suffix| GroupStateKey::new(group(1), KeyspaceId::JOIN_LEFT, suffix.to_be_bytes()))
		.collect();
	expected.sort_by(|left, right| left.as_slice().cmp(right.as_slice()));

	for limit in 1..=6u64 {
		let (page, more) =
			ephemeral_state_page(&state, OPERATOR, GroupStateRange::Group(group(1)), RowLimit::of(limit));
		let cut = (limit as usize).min(expected.len());
		let got: Vec<GroupStateKey> = page.into_iter().map(|(key, _)| key).collect();

		assert_eq!(got, expected[..cut], "a limit of {limit} must hold the first {cut} rows of the range");
		assert_eq!(more, expected.len() > limit as usize, "a limit of {limit} must say whether rows remain");
	}
}

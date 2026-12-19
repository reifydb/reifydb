// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cmp::Reverse;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{
				distinct::{DistinctEntry, DistinctEntryKey},
				due::{CustomManagedLatest, CustomManagedLatestKey},
				join::{JoinLeft, JoinLeftKey, JoinRight, JoinRightKey},
			},
			state::{KeyspaceId, group::GroupId, mask::KeyspaceMask, range::group_inner_range},
		},
		typed::direction::{Asc, Desc},
	},
};
use reifydb_value::{util::hash::Hash128, value::row_number::RowNumber};

use crate::{
	bound::parts,
	persistent::sqlite::{
		SqlitePersistent,
		tests::{open, set_one},
	},
	types::OperatorBatch,
};

const OPERATOR: OperatorId = OperatorId(1);

const LIMIT: u64 = 1024;

fn group(id: u128) -> GroupId {
	GroupId::hashed(Hash128(id))
}

fn encoded_order(groups: &[GroupId]) -> Vec<GroupId> {
	let mut ordered = groups.to_vec();
	ordered.sort_by_key(|group| Reverse(*group.as_bytes()));
	ordered
}

fn seed(store: &SqlitePersistent, groups: &[GroupId]) {
	for group in groups {
		for row in [1u64, 2] {
			set_one::<JoinLeft>(
				store,
				OPERATOR,
				&JoinLeftKey {
					group: Desc(*group),
					row: Asc(RowNumber(row)),
				},
				b"left",
			);
		}
		set_one::<JoinRight>(
			store,
			OPERATOR,
			&JoinRightKey {
				group: Desc(*group),
				row: Asc(RowNumber(1)),
			},
			b"right",
		);
		set_one::<DistinctEntry>(
			store,
			OPERATOR,
			&DistinctEntryKey {
				group: Desc(*group),
				row: Asc(RowNumber(1)),
			},
			b"distinct",
		);
	}
}

fn seed_groupless(store: &SqlitePersistent) {
	set_one::<CustomManagedLatest>(
		store,
		OPERATOR,
		&CustomManagedLatestKey {
			group: Desc(GroupId::hashed(Hash128(9))),
		},
		b"latest",
	);
}

fn keys(batch: OperatorBatch) -> Vec<EncodedKey> {
	batch.items.into_iter().map(|(key, _)| key.into_encoded()).collect()
}

fn sweep(store: &SqlitePersistent, groups: &[GroupId]) -> Vec<EncodedKey> {
	keys(store.group_page_after(OPERATOR, groups, None, LIMIT, KeyspaceMask::all()).unwrap())
}

#[test]
fn a_group_set_sweep_answers_with_exactly_what_the_single_group_sweeps_answer_with() {
	let store = open();
	let groups = [group(11), group(22), group(33)];
	seed(&store, &groups);

	let mut expected: Vec<EncodedKey> = Vec::new();
	for group in encoded_order(&groups) {
		expected.extend(keys(store.range_batch(OPERATOR, group_inner_range(group), LIMIT).unwrap()));
	}

	assert_eq!(sweep(&store, &encoded_order(&groups)), expected);
	assert_eq!(expected.len(), 12, "three groups each hold two join left, one join right and one distinct");
}

#[test]
fn a_group_set_sweep_answers_in_encoded_key_order() {
	let store = open();
	let groups = [group(11), group(22), group(33)];
	seed(&store, &groups);

	let swept = sweep(&store, &groups);
	let mut sorted = swept.clone();
	sorted.sort_by(|left, right| left.as_slice().cmp(right.as_slice()));

	assert_eq!(swept, sorted);
}

#[test]
fn a_group_outside_the_set_is_never_answered_with() {
	let store = open();
	let groups = [group(11), group(22), group(33)];
	seed(&store, &groups);

	let asked = [group(11), group(33)];
	let swept = sweep(&store, &asked);

	assert!(!swept.is_empty());
	for key in &swept {
		let (found, _, _) = parts(key);
		assert!(asked.contains(&found), "{found} was never asked for");
	}
	assert_eq!(swept.len(), 8);
}

#[test]
fn a_groupless_keyspace_answers_only_when_root_is_in_the_set() {
	let store = open();
	let groups = [group(11), group(22)];
	seed(&store, &groups);
	seed_groupless(&store);

	let latest = |key: &EncodedKey| parts(key).1 == KeyspaceId::CUSTOM_MANAGED_LATEST;

	assert!(!sweep(&store, &groups).iter().any(latest));
	assert!(sweep(&store, &[GroupId::ROOT, group(11)]).iter().any(latest));
}

#[test]
fn a_one_group_set_sweep_matches_the_single_group_range_sweep() {
	let store = open();
	let groups = [group(11), group(22)];
	seed(&store, &groups);

	let expected = keys(store.range_batch(OPERATOR, group_inner_range(group(11)), LIMIT).unwrap());

	assert_eq!(sweep(&store, &[group(11)]), expected);
	assert_eq!(expected.len(), 4);
}

#[test]
fn an_empty_group_set_answers_with_nothing() {
	let store = open();
	seed(&store, &[group(11)]);

	assert!(sweep(&store, &[]).is_empty());
}

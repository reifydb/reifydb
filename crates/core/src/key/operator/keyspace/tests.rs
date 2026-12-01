// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_codec::row::{operator::state::OperatorState, pod::EncodedPodRow};
use reifydb_value::{
	util::hash::Hash128,
	value::{datetime::DateTime, row_number::RowNumber},
};

use super::{
	KEYSPACES, RootSibling, every_keyspace_carries_its_group, every_keyspace_round_trips, group_scoped_keyspaces,
	root_sibling,
};
use crate::{
	key::{
		operator::{
			keyspace::{
				join::{JoinRowForgetState, JoinRowForgetSuffix},
				window::RowIndex,
			},
			state::{GroupId, KeyspaceId},
		},
		typed::direction::Asc,
	},
	state::typed::{SuffixBytes, typed_key},
};

fn catalogue() -> Vec<(&'static str, KeyspaceId, bool)> {
	KEYSPACES.iter().map(|spec| (spec.name, spec.id, spec.range_cached)).collect()
}

#[test]
fn every_registered_keyspace_answers_what_it_implies_outside_its_group() {
	let suffix = JoinRowForgetSuffix {
		side: Asc(0),
		row: Asc(RowNumber(1)),
	}
	.to_suffix_bytes();
	let row = JoinRowForgetState {
		at: DateTime::default(),
	}
	.encode_state()
	.unwrap();
	let mut derived = Vec::new();
	for spec in KEYSPACES {
		if spec.id == KeyspaceId::SESSION_MEMBER {
			continue;
		}
		if let RootSibling::Derived(_) = root_sibling(GroupId::hashed(Hash128(7)), spec.id, &suffix, &row) {
			derived.push(spec.name);
		}
	}
	assert_eq!(
		derived,
		vec!["JOIN_ROW_FORGET"],
		"only a keyspace whose ROOT key is a function of its own key and row may be forgotten by \
		 construction; any other name here claims a derivation it does not have"
	);
}

#[test]
fn a_session_member_derives_the_row_index_entry_of_its_partition() {
	let suffix = Asc(RowNumber(9)).to_suffix_bytes();
	let derived = root_sibling(
		GroupId::window(Hash128(7), 5),
		KeyspaceId::SESSION_MEMBER,
		&suffix,
		&EncodedPodRow::new(&[]),
	);
	let RootSibling::Derived(key) = derived else {
		panic!("a session member must derive the row index entry it shadows");
	};
	assert_eq!(key, typed_key::<RowIndex>(GroupId::hashed(Hash128(7)), &Asc(RowNumber(9))));
}

#[test]
fn every_keyspace_names_itself_the_way_its_id_does() {
	for (name, id, _) in catalogue() {
		assert_eq!(name, id.name(), "{name} and its id disagree on the name");
	}
}

#[test]
fn no_two_keyspaces_claim_the_same_id() {
	let mut seen = HashSet::new();
	for (name, id, _) in catalogue() {
		assert!(seen.insert(id), "{name} reuses an id another keyspace already claims");
	}
	assert_eq!(seen.len(), 51, "a keyspace was added or removed without updating the catalogue size");
}

#[test]
fn join_and_split_are_inverse_for_every_keyspace() {
	every_keyspace_round_trips();
}

#[test]
fn a_group_survives_join_and_split_for_every_keyspace() {
	every_keyspace_carries_its_group();
}

#[test]
fn the_group_scoped_keyspace_count_is_pinned() {
	assert_eq!(KEYSPACES.len(), 51, "a keyspace was added or removed without revisiting the group scope split");
	assert_eq!(group_scoped_keyspaces(), 22, "a keyspace changed group scope; confirm its key layout meant to");
}

#[test]
fn the_catalogue_covers_every_id_the_substrate_declares() {
	let source = include_str!("../state/mod.rs");
	let body = source
		.split("impl KeyspaceId {")
		.nth(1)
		.expect("the KeyspaceId impl block is where the constants are declared");
	let declared = body
		.split("\n}\n")
		.next()
		.expect("the impl block is closed")
		.lines()
		.filter(|line| {
			let line = line.trim_start();
			line.starts_with("pub const") && line.contains("Self(")
		})
		.count();
	assert_eq!(
		catalogue().len(),
		declared,
		"the substrate declares {declared} keyspace ids and the catalogue types {}",
		catalogue().len()
	);
}

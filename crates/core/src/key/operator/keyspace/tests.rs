// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_codec::row::{operator::state::OperatorState, pod::EncodedPodRow};
use reifydb_value::{
	util::hash::Hash128,
	value::{datetime::DateTime, row_number::RowNumber},
};

use super::{KEYSPACES, KeyspaceVisitor, RootSibling, dispatch, group_scoped_id, root_sibling};
use crate::{
	key::{
		operator::{
			keyspace::{
				due::{RollingAgeOut, RollingAgeOutKey, TumblingSeal, TumblingSealSuffix},
				join::{JoinRowForgetState, JoinRowForgetSuffix},
				operator_queue::{DueOperatorQueueKey, OPERATOR_QUEUES, operator_queue_slot},
				window::RowIndex,
			},
			state::{KeyspaceId, group::GroupId},
			traits::{Keyspace, group_scoped},
		},
		typed::{
			BoundedKey, DenseKey,
			direction::{Asc, Desc},
		},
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
		if let RootSibling::Derived(_)
		| RootSibling::OperatorQueue {
			..
		} = root_sibling(GroupId::hashed(Hash128(7)), spec.id, &suffix, &row)
		{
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
	assert_eq!(seen.len(), 38, "a keyspace was added or removed without updating the catalogue size");
}

#[test]
fn join_and_split_are_inverse_for_every_keyspace() {
	for spec in KEYSPACES {
		dispatch(spec.id, RoundTrips).expect("every catalogued keyspace dispatches");
	}
}

#[test]
fn a_group_survives_join_and_split_for_every_keyspace() {
	for spec in KEYSPACES {
		dispatch(spec.id, CarriesItsGroup).expect("every catalogued keyspace dispatches");
	}
}

#[test]
fn the_group_scoped_keyspace_count_is_pinned() {
	assert_eq!(KEYSPACES.len(), 38, "a keyspace was added or removed without revisiting the group scope split");
	let group_scoped_keyspaces = KEYSPACES
		.iter()
		.filter(|spec| group_scoped_id(spec.id).expect("every catalogued keyspace dispatches"))
		.count();
	assert_eq!(group_scoped_keyspaces, 23, "a keyspace changed group scope; confirm its key layout meant to");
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
		catalogue().len() + OPERATOR_QUEUES.len(),
		declared,
		"the substrate declares {declared} keyspace ids and the catalogue plus the queues type {}",
		catalogue().len() + OPERATOR_QUEUES.len()
	);
}

struct RoundTrips;

impl KeyspaceVisitor for RoundTrips {
	type Output = ();

	fn visit<K: Keyspace>(self) {
		round_trips::<K>();
	}
}

struct CarriesItsGroup;

impl KeyspaceVisitor for CarriesItsGroup {
	type Output = ();

	fn visit<K: Keyspace>(self) {
		carries_its_group::<K>();
	}
}

fn round_trips<K: Keyspace>() {
	let mut suffix = <K::Suffix as BoundedKey>::low();
	for step in 0..4 {
		let key = K::join(GroupId::hashed(Hash128(9)), suffix.clone());
		let (group, split) = K::split(&key);
		assert_eq!(split, suffix, "{}: step {step}: a suffix must survive join then split", K::NAME);
		assert_eq!(
			K::join(group, split.clone()),
			key,
			"{}: step {step}: split then join must return the same key",
			K::NAME
		);
		let (again_group, again_split) = K::split(&K::join(group, split.clone()));
		assert_eq!(
			(again_group, again_split),
			(group, split),
			"{}: step {step}: a second round trip must not drift, or the container's identity is \
			 lost on every rewrite",
			K::NAME
		);
		match suffix.successor() {
			Some(next) => suffix = next,
			None => break,
		}
	}
}

fn carries_its_group<K: Keyspace>() {
	let inside_one_group = group_scoped::<K>();
	let mut suffix = <K::Suffix as BoundedKey>::low();
	for step in 0..4 {
		for group in [
			GroupId::ROOT,
			GroupId::hashed(Hash128(1)),
			GroupId::hashed(Hash128(9)),
			GroupId::hashed(Hash128(u128::MAX)),
		] {
			let (back, _) = K::split(&K::join(group, suffix.clone()));
			if inside_one_group {
				assert_eq!(
					back,
					group,
					"{}: step {step}: a group must survive join then split",
					K::NAME
				);
			} else {
				assert_eq!(
					back,
					GroupId::ROOT,
					"{}: step {step}: a keyspace with no group column must collapse every group to \
					 ROOT, or its writers believe a group is kept that the key cannot hold",
					K::NAME
				);
			}
		}
		if inside_one_group {
			let distinct = K::join(GroupId::hashed(Hash128(1)), suffix.clone());
			let other = K::join(GroupId::hashed(Hash128(9)), suffix.clone());
			assert_ne!(
				distinct.to_suffix_bytes(),
				other.to_suffix_bytes(),
				"{}: step {step}: two groups holding the same suffix must not encode to one primary key",
				K::NAME
			);
		}
		match suffix.successor() {
			Some(next) => suffix = next,
			None => break,
		}
	}
}

#[test]
fn the_queue_ids_fill_0xe0_to_0xe8_in_slot_order() {
	// The slot is read straight off the id, so a queue out of place lands in another queue's map.
	for (index, spec) in OPERATOR_QUEUES.iter().enumerate() {
		assert_eq!(spec.id.0 as usize, 0xE0 + index, "{} sits outside its slot in the queue block", spec.name);
		assert_eq!(operator_queue_slot(spec.id), Some(index), "{} must map to its own slot", spec.name);
	}
	for raw in 0..=u8::MAX {
		assert_eq!(
			KeyspaceId(raw).is_operator_queue(),
			(0xE0..=0xE8).contains(&raw),
			"{:#04x} must be a queue exactly when it sits in the queue block",
			raw
		);
	}
}

#[test]
fn every_queue_and_only_a_queue_carries_the_queue_prefix() {
	// The name is the sqlite table and the metric label; a queue without the prefix reads as state in both.
	for spec in OPERATOR_QUEUES {
		assert!(
			spec.name.starts_with("OPERATOR_QUEUE_"),
			"{} must carry the OPERATOR_QUEUE_ prefix",
			spec.name
		);
		assert_eq!(spec.id.name(), spec.name, "{} and its id disagree on the name", spec.name);
	}
	for spec in KEYSPACES.iter().filter(|spec| !spec.id.is_operator_queue()) {
		assert!(!spec.name.starts_with("OPERATOR_QUEUE_"), "{} is state but named like a queue", spec.name);
	}
}

#[test]
fn the_seal_and_age_out_queues_put_an_earlier_threshold_first_whatever_its_tail() {
	// A descending threshold puts the latest due at the queue head, so the earliest window seals last.
	for (early, late) in [(0u64, 1u64), (1, 2), (255, 256), (u64::MAX - 1, u64::MAX)] {
		let early_age_out = RollingAgeOutKey {
			threshold: Asc(early),
			owner: Desc(Hash128(0)),
		};
		let late_age_out = RollingAgeOutKey {
			threshold: Asc(late),
			owner: Desc(Hash128(u128::MAX)),
		};
		assert!(early_age_out.to_suffix_bytes() < late_age_out.to_suffix_bytes(), "age out {early} vs {late}");
		assert!(RollingAgeOut::at(&early).to_suffix_bytes() < RollingAgeOut::at(&late).to_suffix_bytes());
		let early_seal = TumblingSealSuffix {
			threshold: Asc(early),
			owner: Desc(Hash128(0)),
			window_start: Desc(0),
		};
		let late_seal = TumblingSealSuffix {
			threshold: Asc(late),
			owner: Desc(Hash128(u128::MAX)),
			window_start: Desc(u64::MAX),
		};
		assert!(early_seal.to_suffix_bytes() < late_seal.to_suffix_bytes(), "seal {early} vs {late}");
		assert!(TumblingSeal::at(&early).to_suffix_bytes() < TumblingSeal::at(&late).to_suffix_bytes());
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::operator::state::{OperatorState, decode};

use super::*;
use crate::{
	operator::state::immutable::min::ImmutableMin,
	window::{
		accumulator::{invertible::moments::Moments, testkit::assert_add_remove_is_inverse},
		coord::ByDateTime,
	},
};

#[test]
fn keyed_invertible_routes_per_key_and_drops_empty_keys() {
	let mut accumulator: CountedAccumulator<KeyedInvertibleAccumulator<u64, Moments>> =
		CountedAccumulator::new(KeyedInvertibleAccumulator::default());
	assert!(accumulator.is_empty());
	assert_eq!(accumulator.finalize(), None);

	accumulator.add(&[(1, 10.0)]);
	accumulator.add(&[(1, 20.0)]);
	accumulator.add(&[(2, 5.0)]);
	let out = accumulator.finalize().expect("non-empty");
	assert_eq!(out.len(), 2);
	assert_eq!(out.get(&1).map(|m| m.sum()), Some(30.0));
	assert_eq!(out.get(&2).map(|m| m.sum()), Some(5.0));

	accumulator.remove(&[(2, 5.0)]);
	let out = accumulator.finalize().expect("non-empty");
	assert_eq!(out.len(), 1, "key 2 drained to empty and was dropped");
	assert!(!out.contains_key(&2));
}

#[test]
fn keyed_invertible_add_remove_is_inverse() {
	assert_add_remove_is_inverse::<KeyedInvertibleAccumulator<u64, Moments>>(
		&[(1u64, 10.0f64), (2, 20.0), (1, 30.0)],
		(3u64, 7.0f64),
	);
}

#[test]
fn keyed_invertible_remove_of_an_unknown_key_is_a_silent_no_op() {
	let mut accumulator: KeyedInvertibleAccumulator<u64, Moments> = KeyedInvertibleAccumulator::default();
	accumulator.add(&[(1, 10.0)]);

	accumulator.remove(&[(2, 10.0)]);

	assert_eq!(accumulator.finalize().map(|o| o.len()), Some(1), "the unknown key must never materialise");
	let out = accumulator.finalize().expect("non-empty");
	assert_eq!(out.get(&1).map(|m| m.sum()), Some(10.0), "the live key must be untouched");
}

#[test]
fn keyed_merge_combines_overlapping_keys_and_keeps_disjoint_ones() {
	let mut older: KeyedInvertibleAccumulator<u64, Moments> = KeyedInvertibleAccumulator::default();
	older.add(&[(1, 10.0)]);
	older.add(&[(2, 5.0)]);
	let mut newer: KeyedInvertibleAccumulator<u64, Moments> = KeyedInvertibleAccumulator::default();
	newer.add(&[(2, 7.0)]);
	newer.add(&[(3, 1.0)]);
	let snapshot = newer.clone();
	let mut whole: KeyedInvertibleAccumulator<u64, Moments> = KeyedInvertibleAccumulator::default();
	for c in [(1, 10.0), (2, 5.0), (2, 7.0), (3, 1.0)] {
		whole.add(&[c]);
	}

	older.merge(&newer);

	assert_eq!(older, whole);
	let out = older.finalize().expect("non-empty");
	assert_eq!(out.get(&1).map(|m| m.sum()), Some(10.0), "a key only in self must survive");
	assert_eq!(out.get(&2).map(|m| m.sum()), Some(12.0), "a key in both must be summed");
	assert_eq!(out.get(&3).map(|m| m.sum()), Some(1.0), "a key only in other must be adopted");
	assert_eq!(newer, snapshot, "the merged-in accumulator must be left untouched");
}

#[test]
fn keyed_merge_with_an_empty_side_is_the_identity() {
	let mut filled: KeyedInvertibleAccumulator<u64, Moments> = KeyedInvertibleAccumulator::default();
	filled.add(&[(1, 10.0)]);
	let before = filled.clone();

	filled.merge(&KeyedInvertibleAccumulator::default());
	assert_eq!(filled, before);

	let mut empty: KeyedInvertibleAccumulator<u64, Moments> = KeyedInvertibleAccumulator::default();
	empty.merge(&before);
	assert_eq!(empty, before);
}

#[test]
fn keyed_merge_then_remove_drops_a_key_that_drains() {
	let mut folded: KeyedInvertibleAccumulator<u64, Moments> = KeyedInvertibleAccumulator::default();
	folded.add(&[(1, 10.0)]);
	let mut pane: KeyedInvertibleAccumulator<u64, Moments> = KeyedInvertibleAccumulator::default();
	pane.add(&[(2, 4.0)]);
	folded.merge(&pane);

	folded.remove(&[(2, 4.0)]);

	let out = folded.finalize().expect("non-empty");
	assert_eq!(out.len(), 1, "key 2 drained to empty and was dropped");
	assert!(!out.contains_key(&2));
}

#[test]
fn keyed_invertible_roundtrip() {
	let mut accumulator: KeyedInvertibleAccumulator<u64, Moments> = KeyedInvertibleAccumulator::default();
	accumulator.add(&[(1, 10.0)]);
	accumulator.add(&[(2, 20.0)]);
	let bytes = accumulator.encode_state().expect("encode");
	let restored: KeyedInvertibleAccumulator<u64, Moments> = decode(&bytes).expect("decode");
	assert_eq!(restored, accumulator);
}

#[test]
fn keyed_compacts_exactly_when_its_inner_accumulator_does() {
	let moments: KeyedInvertibleAccumulator<u64, Moments> = KeyedInvertibleAccumulator::default();
	assert!(moments.compacts());
	let immutable: KeyedInvertibleAccumulator<u64, ImmutableMin<ByDateTime, i64>> =
		KeyedInvertibleAccumulator::default();
	assert!(!immutable.compacts());
}

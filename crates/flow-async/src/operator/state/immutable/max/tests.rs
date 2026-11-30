// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::operator::state::decode;
use reifydb_value::factory::time::millis;

use super::*;
use crate::{
	factory::coord::event_coord_at_millis,
	window::{
		accumulator::{
			CountedAccumulator,
			testkit::{Op, assert_add_remove_is_inverse, assert_arms_agree},
		},
		coord::ByDateTime,
	},
};

#[test]
fn immutable_max_folds_aged_and_keeps_recent_tail_removal_safe() {
	let mut accumulator: ImmutableMax<ByDateTime, i64> = ImmutableMax::immutable(millis(10));
	accumulator.add(&[(event_coord_at_millis(0), 5)]);
	accumulator.add(&[(event_coord_at_millis(5), 8)]);
	accumulator.add(&[(event_coord_at_millis(12), 3)]);
	assert_eq!(accumulator.max(), Some(8));

	accumulator.remove(&[(event_coord_at_millis(0), 5)]);
	assert_eq!(accumulator.max(), Some(8), "aged removal does not disturb the immutable max");

	accumulator.remove(&[(event_coord_at_millis(5), 8)]);
	assert_eq!(accumulator.max(), Some(5), "tail max 8 removed; falls back to immutable 5");
}

#[test]
fn immutable_max_default_never_folds_and_is_fully_invertible() {
	assert_add_remove_is_inverse::<ImmutableMax<ByDateTime, i64>>(
		&[(event_coord_at_millis(1), 10i64), (event_coord_at_millis(2), 20)],
		(event_coord_at_millis(3), 30i64),
	);
	let mut accumulator: ImmutableMax<ByDateTime, i64> = ImmutableMax::default();
	accumulator.add(&[(event_coord_at_millis(0), 5)]);
	accumulator.add(&[(event_coord_at_millis(100), 8)]);
	accumulator.remove(&[(event_coord_at_millis(100), 8)]);
	assert_eq!(accumulator.max(), Some(5), "removing the max reveals the prior max (no folding)");
}

#[test]
fn immutable_max_merge_keeps_the_larger_value_at_a_shared_coordinate() {
	let mut accumulator: ImmutableMax<ByDateTime, i64> = ImmutableMax::default();
	accumulator.add(&[(event_coord_at_millis(0), 9)]);
	let mut other: ImmutableMax<ByDateTime, i64> = ImmutableMax::default();
	other.add(&[(event_coord_at_millis(0), 1)]);

	accumulator.merge(&other);
	assert_eq!(accumulator.max(), Some(9), "merging a smaller value at the same coordinate must not lower the max");
}

#[test]
fn immutable_max_default_merge_leaves_nothing_folded() {
	let mut left: CountedAccumulator<ImmutableMax<ByDateTime, i64>> =
		CountedAccumulator::new(ImmutableMax::default());
	left.add(&[(event_coord_at_millis(0), 9)]);
	let mut right: CountedAccumulator<ImmutableMax<ByDateTime, i64>> =
		CountedAccumulator::new(ImmutableMax::default());
	right.add(&[(event_coord_at_millis(1_000_000), 3)]);

	left.merge(&right);
	assert_eq!(left.inner().max(), Some(9));

	left.remove(&[(event_coord_at_millis(0), 9)]);
	left.remove(&[(event_coord_at_millis(1_000_000), 3)]);
	assert!(left.is_empty(), "every merged row stays retractable while nothing folds");
	assert_eq!(left.finalize(), None);
}

#[test]
fn immutable_max_with_an_immutable_span_beyond_the_data_matches_the_plain_arm() {
	let mut immutable: ImmutableMax<ByDateTime, i64> = ImmutableMax::immutable(millis(1_000));
	let mut plain: ImmutableMax<ByDateTime, i64> = ImmutableMax::default();
	for (slot, value) in [(0, 5i64), (10, 9), (20, 7)] {
		immutable.add(&[(event_coord_at_millis(slot), value)]);
		plain.add(&[(event_coord_at_millis(slot), value)]);
	}

	immutable.remove(&[(event_coord_at_millis(10), 9)]);
	plain.remove(&[(event_coord_at_millis(10), 9)]);
	assert_eq!(immutable.max(), plain.max(), "with nothing folded the two arms must agree");
	assert_eq!(immutable.max(), Some(7));
}

#[test]
fn immutable_max_matches_the_plain_arm_for_in_order_adds() {
	assert_arms_agree(
		ImmutableMax::<ByDateTime, i64>::immutable(millis(5)),
		ImmutableMax::<ByDateTime, i64>::default(),
		&[
			Op::Add((event_coord_at_millis(0), 9)),
			Op::Add((event_coord_at_millis(10), 2)),
			Op::Add((event_coord_at_millis(20), 7)),
			Op::Add((event_coord_at_millis(30), 4)),
		],
		"an immutable span must not change the maximum when every row arrives in order",
	);
}

#[test]
fn immutable_max_merge_keeps_a_branch_maximum_that_predates_the_immutable_line() {
	let mut left: ImmutableMax<ByDateTime, i64> = ImmutableMax::immutable(millis(10));
	left.add(&[(event_coord_at_millis(0), 9)]);

	let mut right: ImmutableMax<ByDateTime, i64> = ImmutableMax::immutable(millis(10));
	right.add(&[(event_coord_at_millis(50), 1)]);
	right.add(&[(event_coord_at_millis(70), 3)]);

	let mut left_first = left.clone();
	left_first.merge(&right);
	let mut right_first = right.clone();
	right_first.merge(&left);

	assert_eq!(left_first.max(), Some(9));
	assert_eq!(right_first.max(), left_first.max(), "merge must not depend on which branch receives");
}

#[test]
fn immutable_max_roundtrip() {
	let mut mx: ImmutableMax<ByDateTime, i64> = ImmutableMax::immutable(millis(10));
	mx.add(&[(event_coord_at_millis(0), 5)]);
	mx.add(&[(event_coord_at_millis(12), 8)]);
	let bytes = mx.encode_state().expect("encode");
	let restored: ImmutableMax<ByDateTime, i64> = decode(&bytes).expect("decode");
	assert_eq!(restored, mx);
}

#[test]
fn immutable_max_compacts_only_with_an_immutable_span() {
	assert!(!ImmutableMax::<ByDateTime, i64>::default().compacts());
	assert!(!ImmutableMax::<ByDateTime, i64>::maybe_immutable(None).compacts());
	assert!(ImmutableMax::<ByDateTime, i64>::immutable(millis(10)).compacts());
}

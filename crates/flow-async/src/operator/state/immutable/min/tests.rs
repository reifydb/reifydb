// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::factory::time::millis;

use super::*;
use crate::{
	factory::coord::event_coord_at_millis,
	window::{
		accumulator::{
			CountedAccumulator,
			testkit::{Op, assert_add_remove_is_inverse, assert_arms_agree, drive},
		},
		coord::ByDateTime,
	},
};

#[test]
fn immutable_min_folds_aged_extreme() {
	let mut accumulator: ImmutableMin<ByDateTime, i64> = ImmutableMin::immutable(millis(10));
	accumulator.add(&[(event_coord_at_millis(0), 2)]);
	accumulator.add(&[(event_coord_at_millis(5), 9)]);
	accumulator.add(&[(event_coord_at_millis(12), 7)]);
	assert_eq!(accumulator.min(), Some(2));
	accumulator.remove(&[(event_coord_at_millis(5), 9)]);
	assert_eq!(accumulator.min(), Some(2), "immutable min 2 survives removal of a live event");
}

#[test]
fn immutable_min_default_never_folds_and_is_fully_invertible() {
	assert_add_remove_is_inverse::<ImmutableMin<ByDateTime, i64>>(
		&[(event_coord_at_millis(1), 10i64), (event_coord_at_millis(2), 20)],
		(event_coord_at_millis(3), 30i64),
	);
	let mut accumulator: ImmutableMin<ByDateTime, i64> = ImmutableMin::default();
	accumulator.add(&[(event_coord_at_millis(0), 5)]);
	accumulator.add(&[(event_coord_at_millis(1_000_000), 8)]);
	accumulator.remove(&[(event_coord_at_millis(0), 5)]);
	assert_eq!(accumulator.min(), Some(8), "removing the min reveals the next min (no folding)");
}

#[test]
fn immutable_min_merge_keeps_the_smaller_value_at_a_shared_coordinate() {
	let mut accumulator: ImmutableMin<ByDateTime, i64> = ImmutableMin::default();
	accumulator.add(&[(event_coord_at_millis(0), 1)]);
	let mut other: ImmutableMin<ByDateTime, i64> = ImmutableMin::default();
	other.add(&[(event_coord_at_millis(0), 9)]);

	accumulator.merge(&other);
	assert_eq!(accumulator.min(), Some(1), "merging a larger value at the same coordinate must not raise the min");
}

#[test]
fn immutable_min_default_merge_leaves_nothing_folded() {
	let mut left: CountedAccumulator<ImmutableMin<ByDateTime, i64>> =
		CountedAccumulator::new(ImmutableMin::default());
	left.add(&[(event_coord_at_millis(0), 5)]);
	let mut right: CountedAccumulator<ImmutableMin<ByDateTime, i64>> =
		CountedAccumulator::new(ImmutableMin::default());
	right.add(&[(event_coord_at_millis(1_000_000), 8)]);

	left.merge(&right);
	assert_eq!(left.inner().min(), Some(5));

	left.remove(&[(event_coord_at_millis(0), 5)]);
	left.remove(&[(event_coord_at_millis(1_000_000), 8)]);
	assert!(left.is_empty(), "every merged row stays retractable while nothing folds");
	assert_eq!(left.finalize(), None);
}

#[test]
fn immutable_min_with_an_immutable_span_beyond_the_data_matches_the_plain_arm() {
	let mut immutable: ImmutableMin<ByDateTime, i64> = ImmutableMin::immutable(millis(1_000));
	let mut plain: ImmutableMin<ByDateTime, i64> = ImmutableMin::default();
	for (slot, value) in [(0, 5i64), (10, 2), (20, 7)] {
		immutable.add(&[(event_coord_at_millis(slot), value)]);
		plain.add(&[(event_coord_at_millis(slot), value)]);
	}

	immutable.remove(&[(event_coord_at_millis(10), 2)]);
	plain.remove(&[(event_coord_at_millis(10), 2)]);
	assert_eq!(immutable.min(), plain.min(), "with nothing folded the two arms must agree");
	assert_eq!(immutable.min(), Some(5));
}

#[test]
fn immutable_min_matches_the_plain_arm_for_in_order_adds() {
	assert_arms_agree(
		ImmutableMin::<ByDateTime, i64>::immutable(millis(5)),
		ImmutableMin::<ByDateTime, i64>::default(),
		&[
			Op::Add((event_coord_at_millis(0), 9)),
			Op::Add((event_coord_at_millis(10), 2)),
			Op::Add((event_coord_at_millis(20), 7)),
			Op::Add((event_coord_at_millis(30), 4)),
		],
		"an immutable span must not change the minimum when every row arrives in order",
	);
}

#[test]
fn immutable_min_closes_at_zero_live_rows_though_the_fold_holds_its_minimum() {
	let ops = [
		Op::Add((event_coord_at_millis(0), 5i64)),
		Op::Add((event_coord_at_millis(50), 8)),
		Op::Remove((event_coord_at_millis(0), 5)),
		Op::Remove((event_coord_at_millis(50), 8)),
	];
	let mut immutable: CountedAccumulator<ImmutableMin<ByDateTime, i64>> =
		CountedAccumulator::new(ImmutableMin::immutable(millis(10)));
	drive(&mut immutable, &ops);
	let mut plain: CountedAccumulator<ImmutableMin<ByDateTime, i64>> =
		CountedAccumulator::new(ImmutableMin::default());
	drive(&mut plain, &ops);

	assert!(plain.is_empty(), "with nothing folded every row stays retractable");
	assert!(immutable.is_empty(), "zero live rows close the window whatever the fold holds");
	assert_eq!(immutable.finalize(), None);
	assert_eq!(immutable.inner().min(), Some(5), "the immutable fold keeps the minimum it folded");
}

#[test]
fn immutable_min_merge_keeps_a_branch_minimum_that_predates_the_immutable_line() {
	let mut left: ImmutableMin<ByDateTime, i64> = ImmutableMin::immutable(millis(10));
	left.add(&[(event_coord_at_millis(0), 5)]);

	let mut right: ImmutableMin<ByDateTime, i64> = ImmutableMin::immutable(millis(10));
	right.add(&[(event_coord_at_millis(50), 7)]);
	right.add(&[(event_coord_at_millis(70), 9)]);

	let mut left_first = left.clone();
	left_first.merge(&right);
	let mut right_first = right.clone();
	right_first.merge(&left);

	assert_eq!(left_first.min(), Some(5));
	assert_eq!(right_first.min(), left_first.min(), "merge must not depend on which branch receives");
}

#[test]
fn immutable_min_compacts_only_with_an_immutable_span() {
	assert!(!ImmutableMin::<ByDateTime, i64>::default().compacts());
	assert!(!ImmutableMin::<ByDateTime, i64>::maybe_immutable(None).compacts());
	assert!(ImmutableMin::<ByDateTime, i64>::immutable(millis(10)).compacts());
}

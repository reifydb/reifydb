// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_value::factory::time::millis;

use super::*;
use crate::{factory::coord::event_coord_at_millis, window::coord::ByDateTime};

#[test]
fn immutable_a_tail_matches_the_btreemap_it_replaced() {
	let immutable = millis(20);
	let mut base: ImmutableBase<ByDateTime, i64> = ImmutableBase::maybe_immutable(Some(immutable));
	let mut tail: BTreeMap<ByDateTime, i64> = BTreeMap::new();
	let mut high_water: Option<ByDateTime> = None;
	let mut immutable_high: Option<ByDateTime> = None;
	let mut immutable_count: u64 = 0;
	let mut aged_apart = false;

	let mut state = 0x2545_F491_4F6C_DD1Du64;
	for step in 0..600u64 {
		state ^= state << 13;
		state ^= state >> 7;
		state ^= state << 17;
		let slot = event_coord_at_millis(
			i64::try_from(step / 4 * 5 + state % 40).expect("test slot offset fits in i64 milliseconds"),
		);
		let value = step as i64;

		if state % 5 == 4 {
			base.remove(&slot);
			tail.remove(&slot);
			assert_eq!(base.tail().len(), tail.len(), "tail length after a remove at step {step}");
			continue;
		}

		let aged = base.push(slot, value);
		let mut expected_aged: Vec<(ByDateTime, i64)> = Vec::new();
		if !matches!(immutable_high, Some(immutable) if slot <= immutable) {
			high_water = Some(match high_water {
				Some(hw) if hw >= slot => hw,
				_ => slot,
			});
			tail.insert(slot, value);
			if let (Some(hw), Some(l)) = (high_water, Some(immutable)) {
				while let Some((&c, _)) = tail.iter().next() {
					if hw.order_key().span_since(c.order_key()) > l {
						immutable_high = Some(c);
						immutable_count += 1;
						expected_aged.push(tail.pop_first().expect("non-empty"));
					} else {
						break;
					}
				}
			}
		}

		aged_apart |= !aged.is_empty();
		assert_eq!(aged, expected_aged, "aged coordinates at step {step}");
		assert_eq!(base.immutable_count(), immutable_count, "immutable count at step {step}");
		assert_eq!(base.len(), immutable_count + tail.len() as u64, "total at step {step}");
		assert_eq!(
			base.tail().iter().map(|(c, v)| (*c, *v)).collect::<Vec<_>>(),
			tail.iter().map(|(c, v)| (*c, *v)).collect::<Vec<_>>(),
			"live tail at step {step}"
		);
	}

	assert!(aged_apart, "the run must actually fold something, or it proves nothing about aging");
	assert!(!tail.is_empty(), "the run must leave live coordinates behind to compare");
}

#[test]
fn a_coordinate_exactly_one_immutable_span_behind_the_high_water_stays_live() {
	let mut base: ImmutableBase<ByDateTime, i64> = ImmutableBase::maybe_immutable(Some(millis(10)));
	base.push(event_coord_at_millis(0), 1);
	base.push(event_coord_at_millis(10), 2);
	assert_eq!(base.immutable_count(), 0, "a coordinate exactly at the bound is still immutable");
	assert!(base.tail().contains_key(&event_coord_at_millis(0)));

	base.push(event_coord_at_millis(11), 3);
	assert_eq!(base.immutable_count(), 1, "one millisecond past the bound folds");
	assert!(!base.tail().contains_key(&event_coord_at_millis(0)));
}

#[test]
fn a_corrected_coordinate_that_folds_twice_is_still_one_observation() {
	let mut base: ImmutableBase<ByDateTime, i64> = ImmutableBase::maybe_immutable(Some(millis(1)));
	base.push(event_coord_at_millis(0), 10);
	base.push(event_coord_at_millis(2), 20);
	assert_eq!(base.len(), 2);

	base.push(event_coord_at_millis(0), 99);
	assert_eq!(base.len(), 2, "re-folding a corrected coordinate must not count it twice");
}

#[test]
fn a_row_below_the_immutable_line_is_dropped_while_one_just_above_it_still_counts() {
	let mut base: ImmutableBase<ByDateTime, i64> = ImmutableBase::maybe_immutable(Some(millis(1)));
	base.push(event_coord_at_millis(0), 1);
	base.push(event_coord_at_millis(10), 2);
	assert_eq!(base.immutable_count(), 1);
	assert_eq!(base.len(), 2);

	base.push(event_coord_at_millis(0), 99);
	assert_eq!(base.len(), 2, "a row at the immutable line never reaches the tail");

	base.push(event_coord_at_millis(1), 3);
	assert_eq!(base.immutable_count(), 2, "a row one tick above the immutable line is admitted and then folded");
	assert_eq!(base.len(), 3);
}

#[test]
fn removing_the_row_that_set_the_high_water_does_not_lower_the_immutable_line() {
	let mut base: ImmutableBase<ByDateTime, i64> = ImmutableBase::maybe_immutable(Some(millis(10)));
	base.push(event_coord_at_millis(0), 1);
	base.push(event_coord_at_millis(50), 2);
	assert_eq!(base.immutable_count(), 1);

	base.remove(&event_coord_at_millis(50));
	assert!(base.tail().is_empty());

	base.push(event_coord_at_millis(30), 3);
	assert_eq!(base.immutable_count(), 2, "the retracted high water still holds the immutable line");
	assert!(base.tail().is_empty());
}

#[test]
fn absorbing_a_disjoint_branch_keeps_every_observation_from_both_sides() {
	let mut left: ImmutableBase<ByDateTime, i64> = ImmutableBase::maybe_immutable(Some(millis(10)));
	left.push(event_coord_at_millis(0), 1);
	left.push(event_coord_at_millis(50), 2);
	assert_eq!(left.immutable_count(), 1);
	assert_eq!(left.len(), 2);

	let mut right: ImmutableBase<ByDateTime, i64> = ImmutableBase::maybe_immutable(Some(millis(10)));
	right.push(event_coord_at_millis(100), 3);
	right.push(event_coord_at_millis(200), 4);
	assert_eq!(right.immutable_count(), 1);
	assert_eq!(right.len(), 2);

	let mut left_first = left.clone();
	left_first.absorb(&right, |mine, _| *mine);
	let mut right_first = right.clone();
	right_first.absorb(&left, |mine, _| *mine);

	assert_eq!(left_first.len(), 4);
	assert_eq!(right_first.len(), 4, "the merged total must not depend on which branch receives");
}

#[test]
fn absorb_resolves_a_shared_live_coordinate_through_the_combine_rule() {
	let mut left: ImmutableBase<ByDateTime, i64> = ImmutableBase::default();
	left.push(event_coord_at_millis(0), 1);
	let mut right: ImmutableBase<ByDateTime, i64> = ImmutableBase::default();
	right.push(event_coord_at_millis(0), 9);

	left.absorb(&right, |mine, theirs| *mine.max(theirs));

	assert_eq!(left.len(), 1, "a shared coordinate must never count twice");
	assert_eq!(left.tail().get(&event_coord_at_millis(0)), Some(&9));
}

#[test]
fn without_an_immutable_span_no_distance_is_far_enough_to_fold() {
	let mut base: ImmutableBase<ByDateTime, i64> = ImmutableBase::default();
	base.push(event_coord_at_millis(0), 1);
	base.push(event_coord_at_millis(1_000_000), 2);
	base.push(event_coord_at_millis(0), 3);

	assert_eq!(base.immutable_count(), 0);
	assert_eq!(base.tail().len(), 2, "a repeat of a live coordinate corrects it in place");
	assert_eq!(base.tail().get(&event_coord_at_millis(0)), Some(&3));
}

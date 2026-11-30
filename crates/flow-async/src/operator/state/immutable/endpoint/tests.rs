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
fn immutable_endpoint_folds_open_and_tracks_live_close() {
	let mut accumulator: ImmutableEndpoint<ByDateTime, i64> = ImmutableEndpoint::immutable(millis(10));
	accumulator.add(&[(event_coord_at_millis(0), 100)]);
	accumulator.add(&[(event_coord_at_millis(5), 200)]);
	accumulator.add(&[(event_coord_at_millis(12), 300)]);
	assert_eq!(accumulator.open(), Some(&100), "open folded at the earliest observation");
	assert_eq!(accumulator.close(), Some(&300), "close is the latest live observation");

	accumulator.remove(&[(event_coord_at_millis(0), 100)]);
	assert_eq!(accumulator.open(), Some(&100), "aged open removal is a dropped no-op (immutable)");

	accumulator.remove(&[(event_coord_at_millis(12), 300)]);
	assert_eq!(accumulator.close(), Some(&200), "removing the latest reveals the prior latest in the tail");

	accumulator.add(&[(event_coord_at_millis(20), 400)]);
	assert_eq!(accumulator.open(), Some(&100));
	assert_eq!(accumulator.close(), Some(&400));
}

#[test]
fn immutable_endpoint_default_is_fully_invertible() {
	assert_add_remove_is_inverse::<ImmutableEndpoint<ByDateTime, i64>>(
		&[(event_coord_at_millis(1), 10i64), (event_coord_at_millis(3), 30)],
		(event_coord_at_millis(2), 20i64),
	);
}

#[test]
fn immutable_endpoint_default_open_moves_when_the_earliest_row_is_retracted() {
	let mut accumulator: CountedAccumulator<ImmutableEndpoint<ByDateTime, i64>> =
		CountedAccumulator::new(ImmutableEndpoint::default());
	accumulator.add(&[(event_coord_at_millis(0), 100)]);
	accumulator.add(&[(event_coord_at_millis(5), 200)]);
	accumulator.add(&[(event_coord_at_millis(1_000_000), 300)]);
	assert_eq!(accumulator.finalize(), Some((100, 300)));

	accumulator.remove(&[(event_coord_at_millis(0), 100)]);
	assert_eq!(accumulator.inner().open(), Some(&200), "the open is retractable while nothing is folded");
	assert_eq!(accumulator.finalize(), Some((200, 300)));

	accumulator.remove(&[(event_coord_at_millis(5), 200)]);
	accumulator.remove(&[(event_coord_at_millis(1_000_000), 300)]);
	assert!(accumulator.is_empty());
	assert_eq!(accumulator.finalize(), None);
}

#[test]
fn immutable_endpoint_close_is_the_latest_surviving_row_not_the_open() {
	let mut accumulator: ImmutableEndpoint<ByDateTime, i64> = ImmutableEndpoint::immutable(millis(10));
	accumulator.add(&[(event_coord_at_millis(0), 1)]);
	accumulator.add(&[(event_coord_at_millis(5), 2)]);
	accumulator.add(&[(event_coord_at_millis(20), 3)]);

	accumulator.remove(&[(event_coord_at_millis(20), 3)]);
	assert_eq!(accumulator.close(), Some(&2), "close is the latest surviving observation");
	assert_eq!(accumulator.finalize(), Some((1, 2)));
}

#[test]
fn immutable_endpoint_matches_the_plain_arm_for_in_order_adds() {
	assert_arms_agree(
		ImmutableEndpoint::<ByDateTime, i64>::immutable(millis(5)),
		ImmutableEndpoint::<ByDateTime, i64>::default(),
		&[
			Op::Add((event_coord_at_millis(0), 1)),
			Op::Add((event_coord_at_millis(10), 2)),
			Op::Add((event_coord_at_millis(20), 3)),
		],
		"an immutable span must not change the endpoints when every row arrives in order",
	);
}

#[test]
fn immutable_endpoint_merge_keeps_a_branch_open_that_predates_the_immutable_line() {
	let mut left: ImmutableEndpoint<ByDateTime, i64> = ImmutableEndpoint::immutable(millis(10));
	left.add(&[(event_coord_at_millis(0), 1)]);

	let mut right: ImmutableEndpoint<ByDateTime, i64> = ImmutableEndpoint::immutable(millis(10));
	right.add(&[(event_coord_at_millis(50), 5)]);
	right.add(&[(event_coord_at_millis(70), 7)]);

	let mut left_first = left.clone();
	left_first.merge(&right);
	let mut right_first = right.clone();
	right_first.merge(&left);

	assert_eq!(left_first.open(), Some(&1));
	assert_eq!(right_first.open(), left_first.open(), "merge must not depend on which branch receives");
}

#[test]
fn immutable_endpoint_roundtrip() {
	let mut ep: ImmutableEndpoint<ByDateTime, i64> = ImmutableEndpoint::immutable(millis(10));
	ep.add(&[(event_coord_at_millis(0), 100)]);
	ep.add(&[(event_coord_at_millis(12), 300)]);
	let bytes = ep.encode_state().expect("encode");
	let restored: ImmutableEndpoint<ByDateTime, i64> = decode(&bytes).expect("decode");
	assert_eq!(restored, ep);
}

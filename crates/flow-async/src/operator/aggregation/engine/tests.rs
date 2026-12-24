// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::key::operator::state::group::GroupId;
use reifydb_value::util::hash::Hash128;

const PARTITION: Hash128 = Hash128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef);

#[test]
fn a_partition_group_can_never_collide_with_a_window_group_of_the_same_partition() {
	let partition = GroupId::hashed(PARTITION);
	assert_eq!(partition.window_id(), None);
	for window_id in [0u64, 1, u64::MAX - 1] {
		let window = GroupId::window(PARTITION, window_id);
		assert_ne!(partition, window);
		assert_eq!(window.window_id(), Some(window_id));
	}
}

#[test]
fn no_window_group_can_ever_be_the_root_group() {
	for window_id in [0u64, 1, u64::MAX - 1] {
		for partition in [Hash128(0), Hash128(1), Hash128(u128::MAX)] {
			assert_ne!(GroupId::window(partition, window_id), GroupId::ROOT);
		}
	}
}

#[test]
fn a_window_id_orders_its_groups_ahead_of_every_later_window() {
	let earlier = GroupId::window(Hash128(u128::MAX), 7);
	let later = GroupId::window(Hash128(0), 8);
	assert!(earlier > later, "on the wire the raw order is inverted, so the older window sorts first");
}

use reifydb_flow_window::state::seal::coord::Coord;
use reifydb_value::value::duration::Duration;

use super::*;

fn order(millis: i64) -> u64 {
	DateTime::from_epoch_millis(millis).unwrap().to_order()
}

#[test]
fn a_bucket_stamps_the_same_time_regardless_of_what_arrived_in_it() {
	let bucket = order(1_700_000_000_000);

	assert_eq!(
		<ByDateTime as Coord>::from_order(bucket),
		ByDateTime(DateTime::from_epoch_millis(1_700_000_000_000).unwrap())
	);
	assert_eq!(
		<ByDateTime as Coord>::from_order(bucket),
		<ByDateTime as Coord>::from_order(bucket),
		"the stamp depends on the bucket alone, so it cannot vary between two runs"
	);
}

#[test]
fn adjacent_buckets_get_distinct_stamps_in_bucket_order() {
	let first = <ByDateTime as Coord>::from_order(order(1_700_000_000_000));
	let second = <ByDateTime as Coord>::from_order(order(1_700_000_001_000));

	assert!(first < second, "bucket order must survive into #time");
	assert_eq!(second.0 - first.0, Duration::from_seconds(1).unwrap(), "a 1s bucket step is 1s in #time");
}

#[test]
fn a_far_future_bucket_saturates_rather_than_wrapping() {
	assert_eq!(<ByDateTime as Coord>::from_order(u64::MAX), ByDateTime(DateTime::MAX));
	assert!(<ByDateTime as Coord>::from_order(u64::MAX) > <ByDateTime as Coord>::from_order(1_700_000_000_000));
}

#[test]
fn the_zero_bucket_maps_to_the_earliest_instant() {
	assert_eq!(<ByDateTime as Coord>::from_order(0), ByDateTime(DateTime::MIN));
}

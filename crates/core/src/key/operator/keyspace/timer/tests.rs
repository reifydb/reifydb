// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{TimerWheelKey, timer_id};
use crate::key::typed::{
	direction::Direction,
	layout::{KeyColumnType, KeyLayout},
};

#[test]
fn a_timer_id_of_any_length_narrows_to_the_key_width() {
	for len in [0usize, 1, 16, 25, 4096] {
		let bytes = vec![0xABu8; len];
		assert_eq!(timer_id(&bytes).len(), 16, "an id of {len} bytes must still key on sixteen");
	}
}

#[test]
fn distinct_timer_ids_stay_distinct_after_narrowing() {
	let long = vec![0x11u8; 25];
	let mut other = long.clone();
	other[24] = 0x12;
	assert_ne!(timer_id(&long), timer_id(&other));
	assert_ne!(timer_id(b""), timer_id(b"\0"));
}

#[test]
fn a_timer_id_is_stable_across_calls() {
	assert_eq!(timer_id(b"seal:window:7"), timer_id(b"seal:window:7"));
}

#[test]
fn the_wheel_leads_on_due_time() {
	assert_eq!(TimerWheelKey::COLUMNS[0].name, "due");
	assert_eq!(TimerWheelKey::COLUMNS[0].direction, Direction::Asc);
	assert_eq!(TimerWheelKey::COLUMNS[2].ty, KeyColumnType::Bytes);
}

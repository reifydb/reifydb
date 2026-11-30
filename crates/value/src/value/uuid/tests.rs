// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::clock::testing::{TestClock, TestRng};

fn test_clock_and_rng() -> (TestClock, TestClock, TestRng) {
	let clock = TestClock::from_millis(1000);
	(clock.clone(), clock, TestRng)
}

#[cfg(feature = "host")]
#[test]
fn test_uuid4_generate() {
	let uuid4 = Uuid4::generate();
	assert_eq!(uuid4.get_version_num(), 4);
}

#[cfg(feature = "host")]
#[test]
fn test_uuid4_equality() {
	let std_uuid = StdUuid::new_v4();
	let uuid4_a = Uuid4(std_uuid);
	let uuid4_b = Uuid4(std_uuid);
	let uuid4_c = Uuid4::generate();

	assert_eq!(uuid4_a, uuid4_b);
	assert_ne!(uuid4_a, uuid4_c);
}

#[cfg(feature = "host")]
#[test]
fn test_uuid4_ordering() {
	let uuid4_a = Uuid4::generate();
	let uuid4_b = Uuid4::generate();

	let cmp1 = uuid4_a.cmp(&uuid4_b);
	let cmp2 = uuid4_a.cmp(&uuid4_b);
	assert_eq!(cmp1, cmp2);

	assert_eq!(uuid4_a.cmp(&uuid4_a), Ordering::Equal);
}

#[cfg(feature = "host")]
#[test]
fn test_uuid4_display() {
	let std_uuid = StdUuid::new_v4();
	let uuid4 = Uuid4(std_uuid);

	assert_eq!(format!("{}", uuid4), format!("{}", std_uuid));
}

#[test]
fn test_uuid7_generate() {
	let (_, clock, rng) = test_clock_and_rng();
	let uuid7 = Uuid7::generate(&clock, &rng);
	assert_eq!(uuid7.get_version_num(), 7);
}

#[test]
fn test_uuid7_equality() {
	let (mock, clock, rng) = test_clock_and_rng();
	let uuid7_a = Uuid7::generate(&clock, &rng);
	let uuid7_b = Uuid7(uuid7_a.0);
	mock.advance_millis(1);
	let uuid7_c = Uuid7::generate(&clock, &rng);

	assert_eq!(uuid7_a, uuid7_b);
	assert_ne!(uuid7_a, uuid7_c);
}

#[test]
fn test_uuid7_ordering() {
	let (mock, clock, rng) = test_clock_and_rng();
	let uuid7_a = Uuid7::generate(&clock, &rng);
	mock.advance_millis(1);
	let uuid7_b = Uuid7::generate(&clock, &rng);

	let cmp1 = uuid7_a.cmp(&uuid7_b);
	let cmp2 = uuid7_a.cmp(&uuid7_b);
	assert_eq!(cmp1, cmp2);

	assert_eq!(uuid7_a.cmp(&uuid7_a), Ordering::Equal);
}

#[test]
fn test_uuid7_display() {
	let (_, clock, rng) = test_clock_and_rng();
	let uuid7 = Uuid7::generate(&clock, &rng);
	let display = format!("{}", uuid7);
	assert!(!display.is_empty());
}

#[test]
fn test_uuid7_timestamp_ordering() {
	let (mock, clock, rng) = test_clock_and_rng();
	let uuid7_first = Uuid7::generate(&clock, &rng);
	mock.advance_millis(1);
	let uuid7_second = Uuid7::generate(&clock, &rng);

	assert!(uuid7_first < uuid7_second);
}

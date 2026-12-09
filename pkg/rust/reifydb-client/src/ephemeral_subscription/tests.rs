// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
#[should_panic(expected = "throttle must not be negative")]
fn negative_throttle_panics_naming_the_knob() {
	// A negative throttle must be rejected at construction, never carried into the subscribe options.
	Throttle::new(Duration::from_seconds(-5).unwrap());
}

#[test]
#[should_panic(expected = "linger must not be negative")]
fn negative_linger_panics_naming_the_knob() {
	// A negative linger must be rejected at construction, never carried into the subscribe options.
	Linger::new(Duration::from_seconds(-5).unwrap());
}

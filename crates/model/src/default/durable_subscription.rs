// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::duration::Duration;

use super::testing;

pub const BATCH_DEFAULT: u64 = 100;
pub const BATCH_DEFAULT_TESTING: u64 = 100;

pub fn batch_default() -> u64 {
	if testing() {
		BATCH_DEFAULT_TESTING
	} else {
		BATCH_DEFAULT
	}
}

pub const BATCH_MAX: u64 = 10_000;
pub const BATCH_MAX_TESTING: u64 = 10_000;

pub fn batch_max() -> u64 {
	if testing() {
		BATCH_MAX_TESTING
	} else {
		BATCH_MAX
	}
}

pub const LEASE_DEFAULT: Duration = Duration::from_seconds_const(30);
pub const LEASE_DEFAULT_TESTING: Duration = Duration::from_seconds_const(30);

pub fn lease_default() -> Duration {
	if testing() {
		LEASE_DEFAULT_TESTING
	} else {
		LEASE_DEFAULT
	}
}

pub const LEASE_MAX: Duration = Duration::from_hours_const(1);
pub const LEASE_MAX_TESTING: Duration = Duration::from_hours_const(1);

pub fn lease_max() -> Duration {
	if testing() {
		LEASE_MAX_TESTING
	} else {
		LEASE_MAX
	}
}

pub const IDLE_CAP: Duration = Duration::from_seconds_const(60);
pub const IDLE_CAP_TESTING: Duration = Duration::from_seconds_const(60);

pub fn idle_cap() -> Duration {
	if testing() {
		IDLE_CAP_TESTING
	} else {
		IDLE_CAP
	}
}

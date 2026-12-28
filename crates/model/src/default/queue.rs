// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::duration::Duration;

use super::testing;

pub const LEASE_TIMEOUT_INTERVAL: Duration = Duration::from_seconds_const(5);
pub const LEASE_TIMEOUT_INTERVAL_TESTING: Duration = Duration::from_seconds_const(5);

pub fn lease_timeout_interval() -> Duration {
	if testing() {
		LEASE_TIMEOUT_INTERVAL_TESTING
	} else {
		LEASE_TIMEOUT_INTERVAL
	}
}

pub const LEASE_TIMEOUT_BATCH_SIZE: u64 = 1024;
pub const LEASE_TIMEOUT_BATCH_SIZE_TESTING: u64 = 16;

pub fn lease_timeout_batch_size() -> u64 {
	if testing() {
		LEASE_TIMEOUT_BATCH_SIZE_TESTING
	} else {
		LEASE_TIMEOUT_BATCH_SIZE
	}
}

pub const EXPIRE_INTERVAL: Duration = Duration::from_seconds_const(60);
pub const EXPIRE_INTERVAL_TESTING: Duration = Duration::from_seconds_const(60);

pub fn expire_interval() -> Duration {
	if testing() {
		EXPIRE_INTERVAL_TESTING
	} else {
		EXPIRE_INTERVAL
	}
}

pub const EXPIRE_BATCH_SIZE: u64 = 1024;
pub const EXPIRE_BATCH_SIZE_TESTING: u64 = 16;

pub fn expire_batch_size() -> u64 {
	if testing() {
		EXPIRE_BATCH_SIZE_TESTING
	} else {
		EXPIRE_BATCH_SIZE
	}
}

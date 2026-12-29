// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::duration::Duration;

use super::testing;

pub const FLUSH_INTERVAL: Duration = Duration::from_seconds_const(10);
pub const FLUSH_INTERVAL_TESTING: Duration = Duration::from_seconds_const(10);

pub const SAMPLE_INTERVAL: Duration = Duration::from_seconds_const(10);
pub const SAMPLE_INTERVAL_TESTING: Duration = Duration::from_seconds_const(10);

pub const SNAPSHOT_INTERVAL: Option<Duration> = None;
pub const SNAPSHOT_INTERVAL_TESTING: Option<Duration> = None;

pub const SNAPSHOT_TTL: Duration = Duration::from_hours_const(168);
pub const SNAPSHOT_TTL_TESTING: Duration = Duration::from_seconds_const(3600);

pub const SMAPS_INTERVAL: Duration = Duration::from_seconds_const(60);
pub const SMAPS_INTERVAL_TESTING: Duration = Duration::from_seconds_const(60);

pub fn flush_interval() -> Duration {
	if testing() {
		FLUSH_INTERVAL_TESTING
	} else {
		FLUSH_INTERVAL
	}
}

pub fn sample_interval() -> Duration {
	if testing() {
		SAMPLE_INTERVAL_TESTING
	} else {
		SAMPLE_INTERVAL
	}
}

pub fn snapshot_interval() -> Option<Duration> {
	if testing() {
		SNAPSHOT_INTERVAL_TESTING
	} else {
		SNAPSHOT_INTERVAL
	}
}

pub fn snapshot_ttl() -> Duration {
	if testing() {
		SNAPSHOT_TTL_TESTING
	} else {
		SNAPSHOT_TTL
	}
}

pub fn smaps_interval() -> Duration {
	if testing() {
		SMAPS_INTERVAL_TESTING
	} else {
		SMAPS_INTERVAL
	}
}

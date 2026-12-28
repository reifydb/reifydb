// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::duration::Duration;

use super::testing;

pub const EVICT_INTERVAL: Duration = Duration::from_seconds_const(60);
pub const EVICT_INTERVAL_TESTING: Duration = Duration::from_seconds_const(60);

pub const EVICT_BATCH_SIZE: u64 = 1024;
pub const EVICT_BATCH_SIZE_TESTING: u64 = 4;

pub const EVICT_MAX_BATCHES_PER_TICK: u64 = 8;
pub const EVICT_MAX_BATCHES_PER_TICK_TESTING: u64 = 2;

pub const EXPIRE_REST: bool = true;
pub const EXPIRE_REST_TESTING: bool = false;

pub const STARTUP_DELAY: Duration = Duration::from_seconds_const(300);
pub const STARTUP_DELAY_TESTING: Duration = Duration::from_seconds_const(300);

pub const HISTORY_HORIZON_MIN: Duration = Duration::from_hours_const(7 * 24);
pub const HISTORY_HORIZON_MIN_TESTING: Duration = Duration::from_hours_const(7 * 24);

pub const EPOCH_BUCKET_INTERVAL: Duration = Duration::from_seconds_const(60);
pub const EPOCH_BUCKET_INTERVAL_TESTING: Duration = Duration::from_seconds_const(60);

pub const HISTORICAL_GC_BATCH_SIZE: u64 = 50_000;
pub const HISTORICAL_GC_BATCH_SIZE_TESTING: u64 = 16;

pub const HISTORICAL_GC_INTERVAL: Duration = Duration::from_seconds_const(30);
pub const HISTORICAL_GC_INTERVAL_TESTING: Duration = Duration::from_seconds_const(30);

pub fn evict_interval() -> Duration {
	if testing() {
		EVICT_INTERVAL_TESTING
	} else {
		EVICT_INTERVAL
	}
}

pub fn evict_batch_size() -> u64 {
	if testing() {
		EVICT_BATCH_SIZE_TESTING
	} else {
		EVICT_BATCH_SIZE
	}
}

pub fn evict_max_batches_per_tick() -> u64 {
	if testing() {
		EVICT_MAX_BATCHES_PER_TICK_TESTING
	} else {
		EVICT_MAX_BATCHES_PER_TICK
	}
}

pub fn startup_delay() -> Duration {
	if testing() {
		STARTUP_DELAY_TESTING
	} else {
		STARTUP_DELAY
	}
}

pub fn history_horizon_min() -> Duration {
	if testing() {
		HISTORY_HORIZON_MIN_TESTING
	} else {
		HISTORY_HORIZON_MIN
	}
}

pub fn epoch_bucket_interval() -> Duration {
	if testing() {
		EPOCH_BUCKET_INTERVAL_TESTING
	} else {
		EPOCH_BUCKET_INTERVAL
	}
}

pub fn historical_gc_batch_size() -> u64 {
	if testing() {
		HISTORICAL_GC_BATCH_SIZE_TESTING
	} else {
		HISTORICAL_GC_BATCH_SIZE
	}
}

pub fn historical_gc_interval() -> Duration {
	if testing() {
		HISTORICAL_GC_INTERVAL_TESTING
	} else {
		HISTORICAL_GC_INTERVAL
	}
}

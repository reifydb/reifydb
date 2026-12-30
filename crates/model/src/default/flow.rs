// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::num::NonZeroUsize;

use reifydb_value::{byte_size::ByteSize, value::duration::Duration};

use super::testing;

pub const APPLY_ROWS_MAX: NonZeroUsize = NonZeroUsize::new(10_000).unwrap();

pub const TICK: Duration = Duration::from_seconds_const(1);
pub const TICK_TESTING: Duration = Duration::from_seconds_const(1);

pub const SAMPLE_INTERVAL: Duration = Duration::from_seconds_const(60);
pub const SAMPLE_INTERVAL_TESTING: Duration = Duration::from_seconds_const(60);

pub const WAKE_COALESCE: Duration = Duration::from_milliseconds_const(20);
pub const WAKE_COALESCE_TESTING: Duration = Duration::from_milliseconds_const(20);

pub const FULL_WAKE_INTERVAL: Duration = Duration::from_milliseconds_const(100);
pub const FULL_WAKE_INTERVAL_TESTING: Duration = Duration::from_milliseconds_const(1);

pub const AHEAD_MAX: Duration = Duration::from_seconds_const(3_600);
pub const AHEAD_MAX_TESTING: Duration = Duration::from_seconds_const(3_600);

pub const ACTOR_BATCH_SIZE: u16 = 8;
pub const ACTOR_BATCH_SIZE_TESTING: u16 = 8;

pub const PULL_BATCH: ByteSize = ByteSize::from_mib(8);
pub const PULL_BATCH_TESTING: ByteSize = ByteSize::from_kib(16);

pub const LOAD_BATCH: ByteSize = ByteSize::from_mib(8);
pub const LOAD_BATCH_TESTING: ByteSize = ByteSize::from_kib(16);

pub const BACKFILL_PIECE: ByteSize = ByteSize::from_mib(8);
pub const BACKFILL_PIECE_TESTING: ByteSize = ByteSize::from_kib(16);

pub const JOIN_PROBE_BLOCK_SIZE: u64 = 1024;
pub const JOIN_PROBE_BLOCK_SIZE_TESTING: u64 = 16;

pub const LOOKUP_TRACKER_ENTRIES: u64 = 1 << 20;
pub const LOOKUP_TRACKER_ENTRIES_TESTING: u64 = 8;

pub const LOOKUP_CACHE_ENTRIES: u64 = 1 << 18;
pub const LOOKUP_CACHE_ENTRIES_TESTING: u64 = 8;

pub fn apply_rows_max() -> NonZeroUsize {
	APPLY_ROWS_MAX
}

pub fn tick() -> Duration {
	if testing() {
		TICK_TESTING
	} else {
		TICK
	}
}

pub fn sample_interval() -> Duration {
	if testing() {
		SAMPLE_INTERVAL_TESTING
	} else {
		SAMPLE_INTERVAL
	}
}

pub fn wake_coalesce() -> Duration {
	if testing() {
		WAKE_COALESCE_TESTING
	} else {
		WAKE_COALESCE
	}
}

pub fn full_wake_interval() -> Duration {
	if testing() {
		FULL_WAKE_INTERVAL_TESTING
	} else {
		FULL_WAKE_INTERVAL
	}
}

pub fn actor_batch_size() -> u16 {
	if testing() {
		ACTOR_BATCH_SIZE_TESTING
	} else {
		ACTOR_BATCH_SIZE
	}
}

pub fn pull_batch() -> ByteSize {
	if testing() {
		PULL_BATCH_TESTING
	} else {
		PULL_BATCH
	}
}

pub fn load_batch() -> ByteSize {
	if testing() {
		LOAD_BATCH_TESTING
	} else {
		LOAD_BATCH
	}
}

pub fn backfill_piece() -> ByteSize {
	if testing() {
		BACKFILL_PIECE_TESTING
	} else {
		BACKFILL_PIECE
	}
}

pub fn join_probe_block_size() -> u64 {
	if testing() {
		JOIN_PROBE_BLOCK_SIZE_TESTING
	} else {
		JOIN_PROBE_BLOCK_SIZE
	}
}

pub fn lookup_tracker_entries() -> u64 {
	if testing() {
		LOOKUP_TRACKER_ENTRIES_TESTING
	} else {
		LOOKUP_TRACKER_ENTRIES
	}
}

pub fn lookup_cache_entries() -> u64 {
	if testing() {
		LOOKUP_CACHE_ENTRIES_TESTING
	} else {
		LOOKUP_CACHE_ENTRIES
	}
}

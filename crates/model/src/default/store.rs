// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{byte_size::ByteSize, value::duration::Duration};

use super::testing;

pub const MULTI_POINT_BUFFER_TOTAL: ByteSize = ByteSize::from_mib(64);
pub const MULTI_POINT_BUFFER_TOTAL_TESTING: ByteSize = ByteSize::from_kib(32);

pub const MULTI_RANGE_BUFFER_TOTAL: ByteSize = ByteSize::from_mib(64);
pub const MULTI_RANGE_BUFFER_TOTAL_TESTING: ByteSize = ByteSize::from_kib(32);

pub const MULTI_POINT_BUFFER_SHARDS: u16 = 16;
pub const MULTI_POINT_BUFFER_SHARDS_TESTING: u16 = 2;

pub const MULTI_RANGE_BUFFER_SHARDS: u16 = 16;
pub const MULTI_RANGE_BUFFER_SHARDS_TESTING: u16 = 2;

pub const MULTI_FLUSH_INTERVAL: Duration = Duration::from_seconds_const(600);
pub const MULTI_FLUSH_INTERVAL_TESTING: Duration = Duration::from_seconds_const(60);

pub const COMMIT_MERGE_INTERVAL: Duration = Duration::from_seconds_const(1);
pub const COMMIT_MERGE_INTERVAL_TESTING: Duration = Duration::from_seconds_const(1);

pub const MULTI_FLUSH_BUDGET: ByteSize = ByteSize::from_mib(4);
pub const MULTI_FLUSH_BUDGET_TESTING: ByteSize = ByteSize::from_kib(16);

pub const MULTI_BUFFER_BYTES: ByteSize = ByteSize::from_mib(512);
pub const MULTI_BUFFER_BYTES_TESTING: ByteSize = ByteSize::from_mib(128);

pub const MULTI_WAL_AUTOCHECKPOINT_PAGES: u64 = 50_000;
pub const MULTI_WAL_AUTOCHECKPOINT_PAGES_TESTING: u64 = 64;

pub const OPERATOR_BUFFER_ENTRIES: u64 = 1_000_000;
pub const OPERATOR_BUFFER_ENTRIES_TESTING: u64 = 640;

pub const OPERATOR_BUFFER_BYTES: ByteSize = ByteSize::from_mib(128);
pub const OPERATOR_BUFFER_BYTES_TESTING: ByteSize = ByteSize::from_kib(64);

pub const OPERATOR_PAGE_SIZE: ByteSize = ByteSize::from_kib(1);

pub const OPERATOR_POINT_CACHE_BYTES: ByteSize = ByteSize::from_mib(32);
pub const OPERATOR_POINT_CACHE_BYTES_TESTING: ByteSize = ByteSize::from_mib(4);

pub const OPERATOR_POINT_CACHE_ADMIT_READS: u8 = 2;
pub const OPERATOR_POINT_CACHE_ADMIT_READS_TESTING: u8 = 2;

pub const OPERATOR_BUFFER_FLUSH_EVERY: Duration = Duration::from_seconds_const(300);
pub const OPERATOR_BUFFER_FLUSH_EVERY_TESTING: Duration = Duration::from_seconds_const(60);

pub const SINGLE_FLUSH_EVERY: Duration = Duration::from_seconds_const(5);
pub const SINGLE_FLUSH_EVERY_TESTING: Duration = Duration::from_seconds_const(5);

pub const COMMIT_LOG_CHECKPOINT_INTERVAL: Duration = Duration::from_seconds_const(1);

pub const MULTI_FILTER_KEYS_MIN: u64 = 16_000_000;
pub const MULTI_FILTER_KEYS_MIN_TESTING: u64 = 4_096;

pub const OPERATOR_WAL_AUTOCHECKPOINT_PAGES: u64 = 400_000;
pub const OPERATOR_WAL_AUTOCHECKPOINT_PAGES_TESTING: u64 = 64;

pub fn multi_point_buffer_total() -> ByteSize {
	if testing() {
		MULTI_POINT_BUFFER_TOTAL_TESTING
	} else {
		MULTI_POINT_BUFFER_TOTAL
	}
}

pub fn multi_range_buffer_total() -> ByteSize {
	if testing() {
		MULTI_RANGE_BUFFER_TOTAL_TESTING
	} else {
		MULTI_RANGE_BUFFER_TOTAL
	}
}

pub fn multi_point_buffer_shards() -> u16 {
	if testing() {
		MULTI_POINT_BUFFER_SHARDS_TESTING
	} else {
		MULTI_POINT_BUFFER_SHARDS
	}
}

pub fn multi_range_buffer_shards() -> u16 {
	if testing() {
		MULTI_RANGE_BUFFER_SHARDS_TESTING
	} else {
		MULTI_RANGE_BUFFER_SHARDS
	}
}

pub fn multi_flush_interval() -> Duration {
	if testing() {
		MULTI_FLUSH_INTERVAL_TESTING
	} else {
		MULTI_FLUSH_INTERVAL
	}
}

pub fn commit_merge_interval() -> Duration {
	if testing() {
		COMMIT_MERGE_INTERVAL_TESTING
	} else {
		COMMIT_MERGE_INTERVAL
	}
}

pub fn multi_flush_budget() -> ByteSize {
	if testing() {
		MULTI_FLUSH_BUDGET_TESTING
	} else {
		MULTI_FLUSH_BUDGET
	}
}

pub fn multi_buffer_bytes() -> ByteSize {
	if testing() {
		MULTI_BUFFER_BYTES_TESTING
	} else {
		MULTI_BUFFER_BYTES
	}
}

pub fn multi_wal_autocheckpoint_pages() -> u64 {
	if testing() {
		MULTI_WAL_AUTOCHECKPOINT_PAGES_TESTING
	} else {
		MULTI_WAL_AUTOCHECKPOINT_PAGES
	}
}

pub fn operator_buffer_entries() -> u64 {
	if testing() {
		OPERATOR_BUFFER_ENTRIES_TESTING
	} else {
		OPERATOR_BUFFER_ENTRIES
	}
}

pub fn operator_buffer_bytes() -> ByteSize {
	if testing() {
		OPERATOR_BUFFER_BYTES_TESTING
	} else {
		OPERATOR_BUFFER_BYTES
	}
}

pub fn operator_page_size() -> ByteSize {
	OPERATOR_PAGE_SIZE
}

pub fn operator_point_cache_bytes() -> ByteSize {
	if testing() {
		OPERATOR_POINT_CACHE_BYTES_TESTING
	} else {
		OPERATOR_POINT_CACHE_BYTES
	}
}

pub fn operator_point_cache_admit_reads() -> u8 {
	if testing() {
		OPERATOR_POINT_CACHE_ADMIT_READS_TESTING
	} else {
		OPERATOR_POINT_CACHE_ADMIT_READS
	}
}

pub fn operator_buffer_flush_every() -> Duration {
	if testing() {
		OPERATOR_BUFFER_FLUSH_EVERY_TESTING
	} else {
		OPERATOR_BUFFER_FLUSH_EVERY
	}
}

pub fn single_flush_every() -> Duration {
	if testing() {
		SINGLE_FLUSH_EVERY_TESTING
	} else {
		SINGLE_FLUSH_EVERY
	}
}

pub fn commit_log_checkpoint_interval() -> Duration {
	COMMIT_LOG_CHECKPOINT_INTERVAL
}

pub fn multi_filter_keys_min() -> u64 {
	if testing() {
		MULTI_FILTER_KEYS_MIN_TESTING
	} else {
		MULTI_FILTER_KEYS_MIN
	}
}

pub fn operator_wal_autocheckpoint_pages() -> u64 {
	if testing() {
		OPERATOR_WAL_AUTOCHECKPOINT_PAGES_TESTING
	} else {
		OPERATOR_WAL_AUTOCHECKPOINT_PAGES
	}
}

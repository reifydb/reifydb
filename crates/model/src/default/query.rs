// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::byte_size::ByteSize;

use super::testing;

pub const ORACLE_WINDOW_SIZE: u64 = 500;
pub const ORACLE_WINDOW_SIZE_TESTING: u64 = 16;

pub fn oracle_window_size() -> u64 {
	if testing() {
		ORACLE_WINDOW_SIZE_TESTING
	} else {
		ORACLE_WINDOW_SIZE
	}
}

pub const ORACLE_LSN_STEP: u64 = 4096;

pub fn oracle_lsn_step() -> u64 {
	ORACLE_LSN_STEP
}

pub const ROW_BATCH_SIZE: u16 = 128;
pub const ROW_BATCH_SIZE_TESTING: u16 = 4;

pub fn row_batch_size() -> u16 {
	if testing() {
		ROW_BATCH_SIZE_TESTING
	} else {
		ROW_BATCH_SIZE
	}
}

pub const MEMORY_LIMIT: ByteSize = ByteSize::from_gib(1);
pub const MEMORY_LIMIT_TESTING: ByteSize = ByteSize::from_mib(1);

pub fn memory_limit() -> ByteSize {
	if testing() {
		MEMORY_LIMIT_TESTING
	} else {
		MEMORY_LIMIT
	}
}

pub const HELD_MEMORY_LIMIT_MIN: ByteSize = ByteSize::from_mib(512);

pub fn held_memory_limit_min() -> ByteSize {
	HELD_MEMORY_LIMIT_MIN
}

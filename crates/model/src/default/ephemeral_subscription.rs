// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{byte_size::ByteSize, value::duration::Duration};

use super::testing;

pub const LOAD_BATCH: ByteSize = ByteSize::from_mib(8);
pub const LOAD_BATCH_TESTING: ByteSize = ByteSize::from_kib(16);

pub const WAIT_TIMEOUT: Duration = Duration::from_seconds_const(30);
pub const WAIT_TIMEOUT_TESTING: Duration = Duration::from_seconds_const(30);

pub fn load_batch() -> ByteSize {
	if testing() {
		LOAD_BATCH_TESTING
	} else {
		LOAD_BATCH
	}
}

pub fn wait_timeout() -> Duration {
	if testing() {
		WAIT_TIMEOUT_TESTING
	} else {
		WAIT_TIMEOUT
	}
}

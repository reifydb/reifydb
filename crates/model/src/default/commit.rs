// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::byte_size::ByteSize;

use super::testing;

pub const QUEUE_MEMORY_LIMIT: ByteSize = ByteSize::from_mib(64);
pub const QUEUE_MEMORY_LIMIT_TESTING: ByteSize = ByteSize::from_kib(64);

pub fn queue_memory_limit() -> ByteSize {
	if testing() {
		QUEUE_MEMORY_LIMIT_TESTING
	} else {
		QUEUE_MEMORY_LIMIT
	}
}

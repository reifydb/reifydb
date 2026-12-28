// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::byte_size::ByteSize;

pub const SEGMENT_BYTES: ByteSize = ByteSize::from_mib(64);

pub fn segment_bytes() -> ByteSize {
	SEGMENT_BYTES
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ptr;

use super::{host_alloc, host_free};

#[test]
fn every_block_host_alloc_hands_out_is_freed_by_host_free() {
	let sizes = (1..=4096).chain([8191, 8192, 65536, 1 << 20]);
	for size in sizes {
		let block = host_alloc(size);
		assert!(!block.is_null(), "a {size} byte request must be served");
		assert_eq!(block as usize % 8, 0, "a {size} byte block must be 8 byte aligned");
		// SAFETY: block is a live host_alloc block of exactly size bytes, written in bounds then freed
		// once with the size it was allocated with.
		unsafe {
			ptr::write_bytes(block, 0xA5, size);
			assert_eq!(*block.add(size - 1), 0xA5);
			host_free(block, size);
		}
	}
	assert!(host_alloc(0).is_null(), "a zero byte request must allocate nothing");
}

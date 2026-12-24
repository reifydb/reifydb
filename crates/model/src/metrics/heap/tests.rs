// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::HeapSize;

#[derive(HeapSize)]
struct DerivedSample {
	name: String,
	values: Vec<u64>,
	count: u64,
}

#[test]
fn derived_heap_size_sums_all_fields() {
	let sample = DerivedSample {
		name: String::with_capacity(32),
		values: Vec::with_capacity(4),
		count: 7,
	};
	assert_eq!(sample.count, 7);
	assert_eq!(sample.heap_size(), 32 + 4 * 8);
}

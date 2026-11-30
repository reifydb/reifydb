// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{DISK_PAYLOAD_BYTES, MEMORY_BYTES, ROW_NUMBER_CACHE_BYTES, ROW_NUMBER_MEMBERSHIP_BYTES};

#[test]
fn the_memory_set_carries_every_heap_metric_an_operator_emits() {
	for metric in [ROW_NUMBER_CACHE_BYTES, ROW_NUMBER_MEMBERSHIP_BYTES] {
		assert!(MEMORY_BYTES.contains(&metric), "{metric} is emitted as heap but excluded from MEMORY_BYTES");
	}
}

#[test]
fn the_memory_set_excludes_disk() {
	assert!(!MEMORY_BYTES.contains(&DISK_PAYLOAD_BYTES), "disk payload is not resident memory");
}

#[test]
fn every_memory_metric_is_named_once() {
	let mut seen = MEMORY_BYTES.to_vec();
	seen.sort_unstable();
	let before = seen.len();
	seen.dedup();
	assert_eq!(seen.len(), before, "MEMORY_BYTES must not repeat a metric name");
}

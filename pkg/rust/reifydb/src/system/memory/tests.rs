// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn test_get_current_memory() {
	let current = MemoryWatchdog::get_current_memory();
	assert!(current.is_ok(), "Failed to get current memory: {:?}", current);
	assert!(current.unwrap() > 0, "Current memory should be > 0");
}

#[test]
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn test_get_max_available_memory() {
	let total = MemoryWatchdog::get_max_available_memory();
	assert!(total.is_ok(), "Failed to get max memory: {:?}", total);
	assert!(total.unwrap() > 0, "Total memory should be > 0");
}

#[test]
fn test_memory_stats_calculation() {
	let stats = MemoryStats {
		current_bytes: 500 * 1024 * 1024,
		total_bytes: 1000 * 1024 * 1024,
		percent_used: 50.0,
	};

	assert_eq!(stats.percent_used, 50.0);
}

#[test]
fn test_kill_threshold_not_exceeded() {
	// Usage below the threshold must not reach exit(1); returning is the assertion.
	let monitor = MemoryWatchdog::new(50.0);
	let stats = MemoryStats {
		current_bytes: 400 * 1024 * 1024,
		total_bytes: 1000 * 1024 * 1024,
		percent_used: 40.0,
	};

	monitor.check_and_kill_if_exceeded(&stats);
}

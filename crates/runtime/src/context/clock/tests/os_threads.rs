// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
#[test]
fn test_mock_clock_thread_safe() {
	let mock = MockClock::from_millis(1000);
	let mock_clone = mock.clone();

	let handle = thread::spawn(move || {
		mock_clone.advance_millis(500);
		mock_clone.now().to_millis()
	});

	let result = handle.join().unwrap();
	assert_eq!(result, 1500);
	assert_eq!(mock.now().to_millis(), 1500);
}

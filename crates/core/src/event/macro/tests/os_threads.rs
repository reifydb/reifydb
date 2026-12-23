// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread;

use super::*;

#[test]
fn testine_event_send_sync() {
	fn assert_send<T: Send>() {}
	fn assert_sync<T: Sync>() {}

	assert_send::<DefineTestEvent>();
	assert_sync::<DefineTestEvent>();

	let event = DefineTestEvent::new(vec![1, 2, 3], "thread_test".to_string());
	let handle = thread::spawn(move || {
		assert_eq!(event.data(), &vec![1, 2, 3]);
	});
	handle.join().unwrap();
}

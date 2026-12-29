// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Arc, thread};

use reifydb_runtime::sync::mutex::Mutex;

use super::*;

#[tokio::test]
async fn test_wait_for_becomes_true() {
	let counter = Arc::new(Mutex::new(0));
	let counter_clone = counter.clone();

	thread::spawn(move || {
		thread::sleep(Duration::from_milliseconds(50).unwrap().to_std());
		*counter_clone.lock() = 5;
	});

	wait_for(|| *counter.lock() == 5, "Counter should reach 5").await;

	assert_eq!(*counter.lock(), 5);
}

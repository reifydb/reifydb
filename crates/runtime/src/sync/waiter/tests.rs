// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicUsize, Ordering},
};

use super::*;

#[test]
fn callback_fires_exactly_once() {
	let count = Arc::new(AtomicUsize::new(0));
	let c = count.clone();
	let waiter = WaiterHandle::with_callback(Box::new(move || {
		c.fetch_add(1, Ordering::SeqCst);
	}));

	waiter.notify();
	waiter.notify();

	assert_eq!(count.load(Ordering::SeqCst), 1, "one-shot callback must fire exactly once");
	assert!(
		waiter.wait_timeout(Duration::from_milliseconds(0).unwrap()),
		"an already-notified waiter returns immediately"
	);
}

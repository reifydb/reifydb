// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Arc, thread};

use super::*;

#[test]
fn row_with_an_overlay_moves_to_another_thread_and_drops_there() {
	// The overlay block is owned by raw pointer, so a wrong Send impl frees it on the wrong side or twice.
	let row = Row::new(smallvec![base("a", 1)], texts(0..6).into_iter().collect());
	let shared = Arc::new(row.clone());
	let reader = {
		let shared = shared.clone();
		thread::spawn(move || shared.overlay().to_vec())
	};
	let moved = thread::spawn(move || {
		let mut row = row;
		row.push_overlay(Value::Int32(1));
		row.overlay().len()
	});
	assert_eq!(reader.join().unwrap(), texts(0..6));
	assert_eq!(moved.join().unwrap(), 7);
	assert_eq!(shared.overlay(), texts(0..6).as_slice());
}

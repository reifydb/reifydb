// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	alloc::{GlobalAlloc, Layout, System},
	cell::Cell,
};

thread_local! {
	static HELD: Cell<usize> = const { Cell::new(0) };
	static PEAK: Cell<usize> = const { Cell::new(0) };
}

struct Counting;

#[global_allocator]
static COUNTING: Counting = Counting;

// SAFETY: every call is forwarded unchanged to the system allocator; the counters never allocate.
unsafe impl GlobalAlloc for Counting {
	unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
		grown(layout.size());
		// SAFETY: the caller upholds the contract of alloc and the layout is passed on unchanged.
		unsafe { System.alloc(layout) }
	}

	unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
		HELD.set(HELD.get().saturating_sub(layout.size()));
		// SAFETY: the pointer came from System with this layout, because alloc only forwards.
		unsafe { System.dealloc(pointer, layout) }
	}
}

fn grown(size: usize) {
	let held = HELD.get().saturating_add(size);
	HELD.set(held);
	PEAK.set(PEAK.get().max(held));
}

pub(crate) fn peak_bytes<T>(run: impl FnOnce() -> T) -> (T, usize) {
	HELD.set(0);
	PEAK.set(0);
	let result = run();
	(result, PEAK.get())
}

#[test]
fn the_counter_sees_a_reservation_that_is_never_written() {
	// a lazy page is invisible to the system, so only the request size shows a forged count
	let (_, peak) = peak_bytes(|| Vec::<u8>::with_capacity(1 << 30));
	assert!(peak >= 1 << 30, "{peak}");
}

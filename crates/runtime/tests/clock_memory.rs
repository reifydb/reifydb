// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! CLOCK_ENTRY_OVERHEAD was derived from this measurement, so this is the tripwire when the shard layout or the
//! std map changes its per-entry cost. The binary holds exactly one test, or concurrent test threads pollute the
//! live-bytes counter.
#![cfg(not(reifydb_single_threaded))]

use std::{
	alloc::{GlobalAlloc, Layout, System},
	sync::atomic::{AtomicUsize, Ordering},
};

use reifydb_runtime::cache::clock::ClockCache;
use reifydb_value::byte_size::ByteSize;

const ENTRIES: usize = 50_000;
const KEY_LEN: usize = 40;
const ROW_LEN: usize = 64;

struct CountingAllocator;

static LIVE: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every method forwards its caller's layout and pointer contract unchanged to the system
// allocator, so allocation validity, alignment and ownership are exactly System's; the counter is
// an atomic side effect that touches no allocated memory.
unsafe impl GlobalAlloc for CountingAllocator {
	unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
		LIVE.fetch_add(layout.size(), Ordering::Relaxed);
		// SAFETY: layout comes from the caller and is forwarded unchanged.
		unsafe { System.alloc(layout) }
	}

	unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
		LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
		// SAFETY: ptr was allocated by System with this layout and is not used again.
		unsafe { System.dealloc(ptr, layout) }
	}

	unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
		LIVE.fetch_add(new_size, Ordering::Relaxed);
		LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
		// SAFETY: ptr was allocated by System with this layout and new_size is the caller's.
		unsafe { System.realloc(ptr, layout, new_size) }
	}
}

#[global_allocator]
static ALLOC: CountingAllocator = CountingAllocator;

fn point_weight(key: &(u64, Vec<u8>), row: &Vec<u8>) -> usize {
	// Mirrors the operator point cache: an operator id plus encoded key bytes, and encoded row bytes.
	key.1.capacity() + row.capacity()
}

#[test]
fn resident_tracks_the_real_allocator_within_five_percent() {
	// A stale overhead lets the cache sit far above or below its byte budget while the metrics say otherwise.
	let cache: ClockCache<(u64, Vec<u8>), Vec<u8>> = ClockCache::new(ByteSize::from_gib(1), point_weight);

	let before = LIVE.load(Ordering::Relaxed);
	for i in 0..ENTRIES {
		let mut key = vec![0u8; KEY_LEN];
		key[..8].copy_from_slice(&(i as u64).to_le_bytes());
		cache.put((i as u64, key), vec![1u8; ROW_LEN]);
	}
	let allocated = (LIVE.load(Ordering::Relaxed) - before) as f64;

	let usage = cache.memory_usage();
	assert_eq!(usage.entries.as_u64(), ENTRIES as u64);
	assert_eq!(usage.payload.as_bytes(), (ENTRIES * (KEY_LEN + ROW_LEN)) as u64);
	assert_eq!(cache.evictions(), 0, "the calibration must measure resident entries, not churn");

	let reported = usage.resident.as_bytes() as f64;
	let deviation = (reported - allocated).abs() / allocated;
	assert!(
		deviation < 0.05,
		"reported resident {} vs actually allocated {} deviates {:.1}% (>5%): \
		 CLOCK_ENTRY_OVERHEAD no longer matches the real per-entry cost",
		reported,
		allocated,
		deviation * 100.0
	);
}

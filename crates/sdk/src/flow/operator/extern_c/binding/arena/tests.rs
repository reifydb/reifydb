// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_arena_basic() {
	let arena = Arena::new();

	let ptr1 = arena.alloc(100);
	assert!(!ptr1.is_null());

	let ptr2 = arena.alloc(200);
	assert!(!ptr2.is_null());
}

#[test]
fn test_arena_copy_bytes() {
	let arena = Arena::new();

	let data = vec![1u8, 2, 3, 4, 5];
	let ptr = arena.copy_bytes(&data);
	assert!(!ptr.is_null());

	// SAFETY: copy_bytes returned a non-null arena block holding all 5 bytes of data, and the arena
	// outlives these reads.
	unsafe {
		for (i, byte) in data.iter().enumerate().take(5) {
			assert_eq!(*ptr.add(i), *byte);
		}
	}
}

#[test]
fn test_arena_clear() {
	let mut arena = Arena::new();

	arena.alloc(100);
	arena.alloc(200);

	arena.clear();
	let ptr = arena.alloc(50);
	assert!(!ptr.is_null());
}

#[test]
fn test_arena_zero_size() {
	let arena = Arena::new();
	let ptr = arena.alloc(0);
	assert!(ptr.is_null());
}

#[test]
fn test_arena_empty_bytes() {
	let arena = Arena::new();
	let ptr = arena.copy_bytes(&[]);
	assert!(ptr.is_null());
}

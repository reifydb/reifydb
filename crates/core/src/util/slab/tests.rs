// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use super::Slab;

#[derive(Clone, Default, Debug)]
struct Buf {
	bytes: Vec<u8>,
}

#[test]
fn acquire_from_empty_pool_allocates_fresh() {
	let slab: Slab<Buf> = Slab::new(8);
	let a = slab.acquire();
	assert_eq!(Arc::strong_count(&a), 1);
	assert_eq!(slab.len(), 0);
}

#[test]
fn release_then_acquire_returns_same_allocation() {
	let slab: Slab<Buf> = Slab::new(8);
	let mut a = slab.acquire();
	Arc::make_mut(&mut a).bytes.extend_from_slice(b"hello");
	let ptr_before = a.bytes.as_ptr();
	slab.release(a);
	assert_eq!(slab.len(), 1);

	let b = slab.acquire();

	assert_eq!(b.bytes.as_ptr(), ptr_before);
	assert_eq!(slab.len(), 0);
}

#[test]
fn shared_slabs_in_pool_are_skipped_on_acquire() {
	let slab: Slab<Buf> = Slab::new(8);
	let a = slab.acquire();
	let _shadow = a.clone();
	slab.release(a);
	assert_eq!(slab.len(), 1);

	let b = slab.acquire();
	assert_eq!(Arc::strong_count(&b), 1);
	assert!(slab.is_empty());
}

#[test]
fn release_at_cap_drops_overflow() {
	let slab: Slab<Buf> = Slab::new(2);
	let a = slab.acquire();
	let b = slab.acquire();
	let c = slab.acquire();
	slab.release(a);
	slab.release(b);
	assert_eq!(slab.len(), 2);
	slab.release(c);
	assert_eq!(slab.len(), 2);
}

#[test]
fn acquire_handles_pool_with_only_shared_slabs() {
	let slab: Slab<Buf> = Slab::new(8);
	let a = slab.acquire();
	let b = slab.acquire();
	let _shadow_a = a.clone();
	let _shadow_b = b.clone();
	slab.release(a);
	slab.release(b);
	assert_eq!(slab.len(), 2);

	let c = slab.acquire();
	assert_eq!(Arc::strong_count(&c), 1);

	assert!(slab.is_empty());
}

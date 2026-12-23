// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn concurrent_writers_and_readers_never_lose_a_key() {
	// The hot paths take only a read guard while a rebuild holds a write guard at begin and commit.
	// Dual-write starts at begin_rebuild, so every key written after that point must survive the swap
	// no matter which side of the write guard it landed on.
	use std::{sync::Arc, thread};

	let filter = Arc::new(AdaptiveKeyFilter::new());

	let first = filter.begin_rebuild(4096);
	first.feed(&[0]);
	filter.commit_rebuild(first);

	let handle = filter.begin_rebuild(4096);

	let writers: Vec<_> = (0..4u64)
		.map(|t| {
			let filter = Arc::clone(&filter);
			thread::spawn(move || {
				let mut written = Vec::new();
				for i in 0..250u64 {
					let hash = t * 1_000_000 + i + 1;
					filter.add_many(&[hash]);
					written.push(hash);
				}
				written
			})
		})
		.collect();

	handle.feed(&[1, 2, 3]);

	let mut all = Vec::new();
	for writer in writers {
		all.extend(writer.join().unwrap());
	}
	filter.commit_rebuild(handle);

	for hash in all {
		assert!(filter.may_contain(hash), "concurrent write {} was lost", hash);
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn concurrent_writers_flushes_and_materializes_never_drop_a_key() {
	// A chunk materialize publishes a span from rows read outside every lock, then claims it. A key committed
	// and swept while that chunk is in flight is exactly the interleaving a version-stamped coverage
	// interval would have to defend against. Row number doubles as commit version, so a scan at the newest version
	// must contain every row the writer has already published, and any key the read-then-publish race drops shows
	// up as a gap.
	// The upper half of the rows is written a bucket away from the lower half, leaving a row-free band the
	// scan must walk to prove absent; without a gap no span is ever claimable and the workload cannot reach
	// the read-then-publish race this test exists to catch.

	fn row_id(row: u64) -> u64 {
		if row * 2 <= ROWS {
			row
		} else {
			(1u64 << 16) + row
		}
	}

	let (store, _g) = store();
	let rows: u64 = ROWS;
	let published = Arc::new(std::sync::atomic::AtomicU64::new(0));

	std::thread::scope(|s| {
		let writer_store = store.clone();
		let writer_published = published.clone();
		s.spawn(move || {
			for row in 1..=rows {
				commit_set(&writer_store, row_id(row), row, &format!("r{row}"));
				writer_published.store(row, std::sync::atomic::Ordering::Release);
			}
		});

		let flusher_store = store.clone();
		let flusher_published = published.clone();
		s.spawn(move || {
			while flusher_published.load(std::sync::atomic::Ordering::Acquire) < rows {
				flusher_store.flush_all_blocking();
			}
			flusher_store.flush_all_blocking();
		});

		let reader_store = store.clone();
		let reader_published = published.clone();
		s.spawn(move || {
			loop {
				let known = reader_published.load(std::sync::atomic::Ordering::Acquire);
				let seen = scan(&reader_store, u64::MAX);
				for row in 1..=known {
					assert!(
						seen.contains_key(&key(row_id(row))),
						"row {row} was published at version {row} but a scan at the newest \
						 version did not return it; a claimed span dropped a key a concurrent \
						 writer or sweep had already made durable"
					);
				}
				if known >= rows {
					break;
				}
			}
		});
	});

	let final_scan = scan(&store, u64::MAX);
	assert_eq!(final_scan.len(), rows as usize, "every published row must survive the concurrent workload");
	assert!(
		materializes(&store) > 0,
		"the workload must have materialized at least one claim, or it proves nothing"
	);
}

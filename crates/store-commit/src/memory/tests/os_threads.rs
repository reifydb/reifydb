// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{Arc, mpsc},
	thread,
	time::Duration,
};

use super::*;

#[test]
fn a_commit_path_merge_never_waits_for_a_merge_already_running() {
	let rows = Arc::new(MemoryRows::default());
	closed_maps_of_one_tier(&rows, 20);
	let held = rows.merging.lock();
	let (done_tx, done_rx) = mpsc::channel();
	let committer = {
		let rows = Arc::clone(&rows);
		thread::spawn(move || {
			rows.merge(4, ByteSize::from_mib(256), ByteSize::ZERO, 16);
			done_tx.send(()).unwrap();
		})
	};

	let returned = done_rx.recv_timeout(Duration::from_millis(500)).is_ok();
	drop(held);
	committer.join().unwrap();

	assert!(
		returned,
		"a commit-path merge must leave a running merge to finish the work instead of waiting for it"
	);
}

#[test]
fn a_rebuild_finishes_while_a_commit_holds_the_active_map() {
	// The slow rebuild must never need the lock commits take, otherwise one flush stalls every commit.
	let rows = Arc::new(MemoryRows::default());
	closed_maps_of_one_tier(&rows, 20);
	let committing = rows.active.write();
	let (done_tx, done_rx) = mpsc::channel();
	let flusher = {
		let rows = Arc::clone(&rows);
		thread::spawn(move || {
			let rebuilt = rows.rebuild_closed(&dropped(&[(1, 1), (2, 2)]));
			done_tx.send(rebuilt.len()).unwrap();
		})
	};

	let rebuilt = done_rx.recv_timeout(Duration::from_millis(500));
	drop(committing);
	flusher.join().unwrap();

	assert_eq!(rebuilt, Ok(2), "only the two maps that hold dropped rows are rebuilt, without the active lock");
}

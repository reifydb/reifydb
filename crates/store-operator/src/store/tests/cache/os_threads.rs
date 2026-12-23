// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread::spawn;

use super::*;

#[test]
fn a_reader_never_sees_an_older_row_once_the_flush_lets_go_of_the_newer_one() {
	// Filling the cache after settle serves the previous flush's row while the buffer no longer holds the new one.
	let (config, _guard) = SqliteConfig::in_memory();
	let gate = Arc::new(Gate::default());
	let release = Arc::new(ReleaseGate::default());
	let store = open_with(
		&config,
		gate.clone(),
		FlushProbe::Testing(release.clone()),
		BufferedDiskConfig::default().point_cache,
	);
	apply(&store, &[insert(CACHED, 1, "old")]);
	store.flush_all();
	admit(&store, CACHED, 1);
	apply(&store, &[replace(CACHED, 1, "new")]);
	release.armed.store(true, Ordering::SeqCst);
	let flusher = {
		let store = store.clone();
		spawn(move || store.flush_all())
	};
	release.wait_reached();
	let seen = read(&store, CACHED, 1);
	release.release();
	flusher.join().unwrap();
	assert_eq!(
		seen.as_deref(),
		Some("new"),
		"once the flush lets go of the new row, no reader may get the old one back"
	);
}

#[test]
fn a_row_written_after_a_drop_stays_readable_while_their_flush_lets_go_of_it() {
	// A drop marker that outlives the buffered row makes a stored row read as none, so its operator restarts from
	// nothing.
	let (config, _guard) = SqliteConfig::in_memory();
	let gate = Arc::new(Gate::default());
	let release = Arc::new(ReleaseGate::default());
	let store = open_with(
		&config,
		gate.clone(),
		FlushProbe::Testing(release.clone()),
		BufferedDiskConfig::default().point_cache,
	);
	store.drop_operator(OP).unwrap();
	apply(&store, &[insert(CACHED, 1, "row")]);
	release.armed.store(true, Ordering::SeqCst);
	let flusher = {
		let store = store.clone();
		spawn(move || store.flush_all())
	};
	release.wait_reached();
	let seen = read(&store, CACHED, 1);
	release.release();
	flusher.join().unwrap();
	assert_eq!(seen.as_deref(), Some("row"), "a row written after the drop must stay readable through settle");
	assert_eq!(read(&store, CACHED, 1).as_deref(), Some("row"), "the row must still read after the flush");
}

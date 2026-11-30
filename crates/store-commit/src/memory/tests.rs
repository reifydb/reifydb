// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{Arc, mpsc},
	thread,
	time::Duration,
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::common::CommitVersion;
use reifydb_value::{byte_size::ByteSize, util::cowvec::CowVec};

use super::{MemoryRows, chunks_by_key};
use crate::storage::{Read, Remove, Write};

fn key(index: u64) -> EncodedKey {
	EncodedKey::new(index.to_be_bytes().to_vec())
}

fn value(version: u64, len: usize) -> Option<CowVec<u8>> {
	let mut bytes = version.to_be_bytes().to_vec();
	bytes.resize(len.max(8), 0xAB);
	Some(CowVec::new(bytes))
}

fn closed_maps_of_one_tier(rows: &MemoryRows, maps: u64) {
	for version in 1..=maps {
		rows.insert(CommitVersion(version), vec![(key(version), value(version, 40))]);
		rows.close();
	}
}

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
fn a_commit_path_merge_folds_one_run_at_most() {
	let rows = MemoryRows::default();
	closed_maps_of_one_tier(&rows, 20);

	rows.merge(4, ByteSize::from_mib(256), ByteSize::ZERO, 16);

	assert_eq!(rows.stats().closed_maps, 17, "one run of four maps folds into one, the rest waits for the task");
}

fn closed_maps_alternating(rows: &MemoryRows, maps: u64, small: usize, large: usize) {
	for version in 1..=maps {
		let len = if version % 2 == 0 {
			large
		} else {
			small
		};
		rows.insert(CommitVersion(version), vec![(key(version), value(version, len))]);
		rows.close();
	}
}

#[test]
fn small_closed_maps_of_mixed_tiers_merge_down_below_the_close_size() {
	let rows = MemoryRows::default();
	closed_maps_alternating(&rows, 20, 40, 3000);

	rows.merge(4, ByteSize::from_mib(256), ByteSize::from_kib(64), 0);

	let closed = rows.stats().closed_maps;
	assert!(closed < 4, "small maps must keep merging until fewer than a fan-in of them remain, got {closed}");
}

#[test]
fn closed_maps_above_the_close_size_never_join_a_small_map_merge() {
	let rows = MemoryRows::default();
	closed_maps_alternating(&rows, 20, 8 * 1024, 64 * 1024);

	rows.merge(4, ByteSize::from_mib(256), ByteSize::from_kib(4), 0);

	assert_eq!(rows.stats().closed_maps, 20, "maps above the close size merge only by the equal-tier rule");
}

#[test]
fn a_remove_chunk_never_splits_a_key_and_keeps_every_pair() {
	let pairs: Vec<(EncodedKey, CommitVersion)> = (0..300u64)
		.flat_map(|index| (1..=(index % 7 + 1)).map(move |version| (key(index), CommitVersion(version))))
		.collect();

	let chunks = chunks_by_key(pairs.clone(), 64);

	let mut seen: Vec<(EncodedKey, CommitVersion)> = chunks.iter().flatten().cloned().collect();
	let mut expected = pairs;
	seen.sort();
	expected.sort();
	assert_eq!(seen, expected, "chunking must keep every pair exactly once");
	for (index, chunk) in chunks.iter().enumerate() {
		assert!(chunk.len() <= 64, "chunk {index} holds {} pairs, over the limit", chunk.len());
		for later in &chunks[index + 1..] {
			assert!(
				later.iter().all(|(key, _)| chunk.iter().all(|(held, _)| held != key)),
				"a key must sit in exactly one chunk"
			);
		}
	}
}

#[test]
fn a_chunked_remove_leaves_the_same_rows_and_tallies_as_one_pass() {
	let chunked = MemoryRows::default();
	let single = MemoryRows::default();
	for rows in [&chunked, &single] {
		for version in 1..=2u64 {
			let batch = (0..10_000u64).map(|index| (key(index), value(version, 24))).collect();
			rows.insert(CommitVersion(version), batch);
			rows.close();
		}
	}
	let pairs: Vec<(EncodedKey, CommitVersion)> =
		(0..10_000u64).map(|index| (key(index), CommitVersion(1))).collect();

	let (mut chunked_evicted, chunked_emptied) = chunked.remove(pairs.clone());
	let (mut single_evicted, single_emptied) = single.remove_chunk(pairs);

	chunked_evicted.sort_by(|left, right| left.key.cmp(&right.key));
	single_evicted.sort_by(|left, right| left.key.cmp(&right.key));
	assert_eq!(chunked_evicted.len(), single_evicted.len());
	assert!(chunked_evicted.iter().zip(&single_evicted).all(|(left, right)| left.key == right.key
		&& left.version == right.version
		&& left.current == right.current));
	assert_eq!(chunked_emptied, single_emptied);
	assert_eq!(chunked.tallies(), single.tallies(), "chunked removal must leave the same byte and key tallies");
	assert_eq!(chunked.get(&key(42), CommitVersion(9)), single.get(&key(42), CommitVersion(9)));
}

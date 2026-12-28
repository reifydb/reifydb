// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::common::CommitVersion;
use reifydb_value::{byte_size::ByteSize, util::cowvec::CowVec};

use super::{Dropped, MemoryRows, chunks_by_key, dropped_versions};
use crate::storage::{Read, Remove, Write};

mod os_threads;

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
	let mut single_evicted = single.swap_closed(single.rebuild_closed(&dropped_versions(&pairs)));
	let (single_active, single_emptied) = single.remove_active(pairs);
	single_evicted.extend(single_active);

	chunked_evicted.sort_by(|left, right| left.key.cmp(&right.key));
	single_evicted.sort_by(|left, right| left.key.cmp(&right.key));
	assert_eq!(chunked_evicted.len(), single_evicted.len());
	assert!(chunked_evicted
		.iter()
		.zip(&single_evicted)
		.all(|(left, right)| left.key == right.key && left.version == right.version));
	assert_eq!(chunked_emptied, single_emptied);
	assert_eq!(chunked.tallies(), single.tallies(), "chunked removal must leave the same byte and key tallies");
	assert_eq!(chunked.get(&key(42), CommitVersion(9)), single.get(&key(42), CommitVersion(9)));
}

fn dropped(pairs: &[(u64, u64)]) -> Dropped {
	let mut dropped = Dropped::new();
	for (index, version) in pairs {
		dropped.entry(key(*index)).or_insert_with(HashSet::new).insert(CommitVersion(*version));
	}
	dropped
}

fn version_at(rows: &MemoryRows, index: u64) -> Option<CommitVersion> {
	rows.get(key(index).as_slice(), CommitVersion(u64::MAX)).map(|(version, _)| version)
}

#[test]
fn a_reader_between_the_swap_and_the_active_remove_never_sees_an_older_version() {
	// The older version must leave first, otherwise a read falls back to a value that was overwritten.
	let rows = MemoryRows::default();
	rows.insert(CommitVersion(1), vec![(key(1), value(1, 24))]);
	rows.close();
	rows.insert(CommitVersion(2), vec![(key(1), value(2, 24))]);

	let rebuilt = rows.rebuild_closed(&dropped(&[(1, 1), (1, 2)]));
	rows.swap_closed(rebuilt);
	assert_eq!(version_at(&rows, 1), Some(CommitVersion(2)), "the newest version must still answer");

	let (_, emptied) = rows.remove_active(vec![(key(1), CommitVersion(1)), (key(1), CommitVersion(2))]);
	assert_eq!(version_at(&rows, 1), None);
	assert_eq!(emptied, vec![key(1)], "a key no map holds must be reported, or it stays in the gc queue");
}

#[test]
fn a_map_closed_during_the_rebuild_survives_the_swap() {
	// Commits keep closing maps while the rebuild runs, a swap of the whole list would lose their rows.
	let rows = MemoryRows::default();
	closed_maps_of_one_tier(&rows, 2);

	let rebuilt = rows.rebuild_closed(&dropped(&[(1, 1)]));
	rows.insert(CommitVersion(3), vec![(key(3), value(3, 24))]);
	rows.close();
	rows.swap_closed(rebuilt);

	assert_eq!(version_at(&rows, 1), None);
	assert_eq!(version_at(&rows, 2), Some(CommitVersion(2)));
	assert_eq!(version_at(&rows, 3), Some(CommitVersion(3)), "the map closed meanwhile must stay");
}

#[test]
fn a_swap_drops_emptied_maps_and_keeps_the_tallies_exact() {
	// The flush pressure check reads the tallies, a missed row makes it flush too early forever.
	let rows = MemoryRows::default();
	closed_maps_of_one_tier(&rows, 3);

	let rebuilt = rows.rebuild_closed(&dropped(&[(1, 1), (2, 2), (3, 3)]));
	let removed = rows.swap_closed(rebuilt);

	assert_eq!(removed.len(), 3);
	assert_eq!(rows.stats().closed_maps, 0, "an empty map must leave the list");
	assert_eq!(rows.tallies().resident_entries, 0);
	assert_eq!(rows.tallies().resident_bytes, ByteSize::ZERO);
}

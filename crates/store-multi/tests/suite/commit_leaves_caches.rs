// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	ops::Bound,
	slice::from_ref,
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
	thread::scope,
};

use reifydb_codec::{key::encoded::EncodedKeyRange, row::bytes::EncodedBytes};
use reifydb_core::interface::store::{EntryKind, EntryLayout, MultiVersionCommit, MultiVersionGet};
use reifydb_model::{
	common::CommitVersion,
	delta::{Delta, SetPre},
	interface::catalog::{id::object::TableId, storage::StorageId},
	key::{any::TaggedKey, row::RowKey},
	lifecycle::floor::FlushFloor,
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_store_commit::MultiVersionScope;
use reifydb_store_multi::{
	cache::coverage::plan::gap_guard::GapGuard,
	store::StandardMultiStore,
	tier::{TierStorage, point::MultiPointConfig, range::MultiRangeConfig},
};
use reifydb_value::{byte_size::ByteSize, util::cowvec::CowVec};

use crate::common::without_wal;

const STORAGE: StorageId = StorageId::Table(TableId::persistent(1));
const BUCKETS: u64 = 6;
const ROWS_PER_BUCKET: u64 = 120;
const VERSIONS: u64 = 40;
const SAVED_BUCKETS: u64 = 64;
const FULL_BUCKETS: u64 = 8;

type Rows = BTreeMap<u64, String>;

struct StaticFlushFloor(CommitVersion);

impl FlushFloor for StaticFlushFloor {
	fn floor(&self) -> CommitVersion {
		self.0
	}
}

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn store_with(range_bytes: ByteSize) -> (StandardMultiStore, SqliteTempPathGuard) {
	let (store, guard) = StandardMultiStore::testing_memory_with_persistent_sqlite_tiers(
		MultiPointConfig::testing(),
		MultiRangeConfig {
			total_bytes: Some(range_bytes),
			shards: 4,
			gap_guard: GapGuard::DEFAULT,
		},
	);
	(without_wal(store), guard)
}

fn commit(store: &StandardMultiStore, changes: &[(u64, Option<String>)], version: u64) {
	let deltas = changes
		.iter()
		.map(|(row, value)| {
			let key = TaggedKey::from(RowKey::new(STORAGE, *row));
			match value {
				Some(value) => Delta::Set {
					key,
					bytes: EncodedBytes(CowVec::new(value.as_bytes().to_vec())),
					pre: SetPre::Unknown,
				},
				None => Delta::remove_silent(key),
			}
		})
		.collect();
	MultiVersionCommit::commit(store, CowVec::new(deltas), CommitVersion(version)).unwrap();
}

fn flush(store: &StandardMultiStore, cutoff: u64) {
	store.set_flush_floor(Arc::new(StaticFlushFloor(CommitVersion(cutoff))));
	store.flush_pending_blocking();
}

fn scan(store: &StandardMultiStore, read: u64) -> Rows {
	let scope = MultiVersionScope::AsOf {
		read: CommitVersion(read),
	};
	let mut rows = Rows::new();
	for found in store.range(&system_ctx(), RowKey::full_scan(STORAGE).encode(), scope, 64) {
		let found = found.unwrap();
		let TaggedKey::Row(key) = found.key else {
			panic!("a table scan returned a key that is no row: {:?}", found.key);
		};
		let value = String::from_utf8(found.bytes.to_vec()).unwrap();
		assert!(rows.insert(key.row.0, value).is_none(), "a scan at {read} returned row {} twice", key.row.0);
	}
	rows
}

fn get(store: &StandardMultiStore, row: u64, read: u64) -> Option<String> {
	let key = TaggedKey::from(RowKey::new(STORAGE, row));
	store.get(&system_ctx(), from_ref(&key), CommitVersion(read))
		.unwrap()
		.remove(0)
		.map(|found| String::from_utf8(found.bytes.to_vec()).unwrap())
}

fn rows(entries: &[(u64, &str)]) -> Rows {
	entries.iter().map(|(row, value)| (*row, value.to_string())).collect()
}

fn claimed(store: &StandardMultiStore) -> usize {
	store.range_shard_metrics().iter().map(|shard| shard.complete_partitions).sum()
}

fn point_hits(store: &StandardMultiStore) -> u64 {
	store.point_shard_metrics().iter().map(|shard| shard.reads.hits).sum()
}

#[test]
fn a_commit_leaves_the_claim_and_scans_stay_right_at_both_versions() {
	// A commit that takes a cached row out opens a window in which a claimed span is served without it.
	let (store, _guard) = store_with(ByteSize::from_mib(16));
	commit(&store, &[(1, Some("a1".into())), (2, Some("b1".into())), (3, Some("c1".into()))], 1);
	flush(&store, 1);
	let old = rows(&[(1, "a1"), (2, "b1"), (3, "c1")]);
	assert_eq!(scan(&store, 1), old);
	let before = claimed(&store);
	assert!(before > 0, "the scan must have claimed its span, or nothing below reads from the cache");

	commit(&store, &[(1, Some("a2".into())), (2, None), (4, Some("d2".into()))], 2);

	assert_eq!(claimed(&store), before, "a commit changes no row in sqlite, so it must withdraw no claim");
	let new = rows(&[(1, "a2"), (3, "c1"), (4, "d2")]);
	assert_eq!(scan(&store, 1), old, "a reader before the commit must keep every row it had");
	assert_eq!(scan(&store, 2), new, "the buffer must win over the cached update, removal and gap");

	flush(&store, 2);
	assert_eq!(scan(&store, 2), new, "the flush must refresh the cache before the buffer lets go of the rows");
}

#[test]
fn a_commit_leaves_the_point_cache_and_the_flush_refreshes_it() {
	// Without the refresh in the flush, the row the commit left in the cache is served as the current one.
	let (store, _guard) = store_with(ByteSize::from_mib(16));
	commit(&store, &[(1, Some("a1".into())), (2, Some("b1".into()))], 1);
	flush(&store, 1);
	for (row, value) in [(1, "a1"), (2, "b1")] {
		assert_eq!(get(&store, row, 1).as_deref(), Some(value));
	}

	commit(&store, &[(1, Some("a2".into())), (2, None)], 2);

	let hits = point_hits(&store);
	assert_eq!(get(&store, 1, 1).as_deref(), Some("a1"));
	assert_eq!(get(&store, 2, 1).as_deref(), Some("b1"));
	assert_eq!(point_hits(&store), hits + 2, "a commit must leave both cached rows to a reader before it");
	assert_eq!(get(&store, 1, 2).as_deref(), Some("a2"), "the buffer must win over the cached row");
	assert_eq!(get(&store, 2, 2), None, "the buffered removal must win over the cached row");

	flush(&store, 2);
	assert_eq!(get(&store, 1, 2).as_deref(), Some("a2"), "the older cached row must not outlive the flush");
	assert_eq!(get(&store, 2, 2), None, "the removed row must not come back from the cache");
}

fn assert_scan_reads_only_the_cache(store: &StandardMultiStore, read: u64, expected: &Rows) {
	let misses = |store: &StandardMultiStore| -> u64 {
		store.range_shard_metrics().iter().map(|shard| shard.counters.misses).sum()
	};
	let before = misses(store);
	assert_eq!(scan(store, read), *expected);
	assert_eq!(misses(store), before, "the flush changed nothing in sqlite, yet the scan had to go back to it");
}

#[test]
fn a_row_added_and_removed_between_two_flushes_leaves_the_claims_standing() {
	// Otherwise every short-lived row punches a hole into the claims over rows that never changed.
	let (store, _guard) = store_with(ByteSize::from_mib(16));
	commit(&store, &[(1, Some("a".into())), (3, Some("c".into()))], 1);
	flush(&store, 1);
	let kept = rows(&[(1, "a"), (3, "c")]);
	assert_eq!(scan(&store, 1), kept);
	assert_scan_reads_only_the_cache(&store, 1, &kept);

	commit(&store, &[(2, Some("b".into()))], 2);
	commit(&store, &[(2, None)], 3);
	flush(&store, 3);

	assert_scan_reads_only_the_cache(&store, 3, &kept);
	assert_eq!(get(&store, 2, 3), None);
}

#[test]
fn a_write_older_than_the_saved_row_leaves_the_cached_row_standing() {
	// Taking the row out opens a window in which a claimed span is served without a row sqlite holds.
	let (store, _guard) = store_with(ByteSize::from_mib(16));
	let key = RowKey::encoded(STORAGE, 1);
	let kind = EntryKind::Source(STORAGE, EntryLayout::Row);
	let saved = CowVec::new(b"new".to_vec());
	store.persistent()
		.expect("the store must have sqlite, or nothing refuses the older write")
		.set(CommitVersion(5), HashMap::from([(kind, vec![(key, Some(saved))])]))
		.unwrap();
	let expected = rows(&[(1, "new")]);
	assert_eq!(scan(&store, 5), expected);
	assert_scan_reads_only_the_cache(&store, 5, &expected);

	commit(&store, &[(1, Some("old".into()))], 2);
	flush(&store, 2);

	assert_scan_reads_only_the_cache(&store, 5, &expected);
	assert_eq!(get(&store, 1, 5).as_deref(), Some("new"));
}

struct Lcg(u64);

impl Lcg {
	fn next(&mut self, below: u64) -> u64 {
		self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
		(self.0 >> 33) % below
	}
}

fn history() -> Vec<(Vec<(u64, Option<String>)>, Rows)> {
	let mut rng = Lcg(7);
	let mut model = Rows::new();
	let mut versions = vec![(Vec::new(), model.clone())];
	for version in 1..=VERSIONS {
		let mut changes = Vec::new();
		for bucket in 0..BUCKETS {
			for n in 0..ROWS_PER_BUCKET {
				let row = (bucket << 16) | (n + 1);
				let value = match rng.next(if version == 1 {
					2
				} else {
					8
				}) {
					0 | 1 => Some(format!("{row}@{version}")),
					2 if model.contains_key(&row) => None,
					_ => continue,
				};
				match &value {
					Some(value) => model.insert(row, value.clone()),
					None => model.remove(&row),
				};
				changes.push((row, value));
			}
		}
		versions.push((changes, model.clone()));
	}
	versions
}

fn read_until(store: &StandardMultiStore, read: u64, expected: &Rows, running: &AtomicUsize) {
	loop {
		let last = running.load(Ordering::SeqCst) == 0;
		let found = scan(store, read);
		let lost: Vec<_> = expected.iter().filter(|(row, _)| !found.contains_key(row)).collect();
		let extra: Vec<_> = found.iter().filter(|(row, _)| !expected.contains_key(row)).collect();
		let stale: Vec<_> = found
			.iter()
			.filter(|(row, value)| expected.get(row).is_some_and(|want| want != *value))
			.collect();
		assert!(
			lost.is_empty() && extra.is_empty() && stale.is_empty(),
			"a scan at {read} lost {lost:?}, returned removed rows {extra:?} and wrong values {stale:?}"
		);
		for bucket in 0..BUCKETS {
			for n in (0..ROWS_PER_BUCKET).step_by(7) {
				let row = (bucket << 16) | (n + 1);
				assert_eq!(get(store, row, read), expected.get(&row).cloned(), "row {row} at {read}");
			}
		}
		if last {
			return;
		}
	}
}

fn race(range_bytes: ByteSize) -> StandardMultiStore {
	let (store, _guard) = store_with(range_bytes);
	let history = history();
	commit(&store, &history[1].0, 1);
	for version in 2..=VERSIONS {
		let (before, after) = (version - 1, version);
		let running = AtomicUsize::new(2);
		scope(|threads| {
			threads.spawn(|| {
				commit(&store, &history[after as usize].0, after);
				running.fetch_sub(1, Ordering::SeqCst);
			});
			threads.spawn(|| {
				flush(&store, before);
				running.fetch_sub(1, Ordering::SeqCst);
			});
			for _ in 0..3 {
				threads.spawn(|| read_until(&store, before, &history[before as usize].1, &running));
			}
		});
		let running = AtomicUsize::new(1);
		scope(|threads| {
			threads.spawn(|| {
				flush(&store, after);
				running.fetch_sub(1, Ordering::SeqCst);
			});
			for _ in 0..3 {
				threads.spawn(|| read_until(&store, after, &history[after as usize].1, &running));
			}
		});
	}
	store
}

#[test]
fn scans_and_reads_racing_commits_and_flushes_see_exactly_their_version() {
	// Any step that lets a row leave the buffer before the caches hold it shows up here as a lost or stale row.
	let store = race(ByteSize::from_mib(16));
	let hits: u64 = store.range_shard_metrics().iter().map(|shard| shard.counters.hits).sum();
	assert!(hits > 0, "no scan was served by the range cache, so the race under test never ran");
	assert!(point_hits(&store) > 0, "no read was served by the point cache, so the race under test never ran");
}

#[test]
fn scans_racing_commits_and_flushes_stay_right_while_the_range_cache_evicts() {
	// A claim that outlives an evicted row turns that row into a proven absence.
	let store = race(ByteSize::from_kib(48));
	let evictions: u64 = store.range_shard_metrics().iter().map(|shard| shard.counters.evictions).sum();
	assert!(evictions > 0, "the budget never forced an eviction, so the race under test never ran");
}

fn scan_row(store: &StandardMultiStore, row: u64, read: u64) -> Option<String> {
	let at = RowKey::encoded(STORAGE, row);
	let only = EncodedKeyRange::new(Bound::Included(at.clone()), Bound::Included(at));
	let scope = MultiVersionScope::AsOf {
		read: CommitVersion(read),
	};
	store.range(&system_ctx(), only, scope, 2)
		.next()
		.map(|found| String::from_utf8(found.unwrap().bytes.to_vec()).unwrap())
}

#[test]
fn a_scan_before_a_commit_of_half_a_million_rows_keeps_every_saved_row_while_that_commit_runs() {
	// A commit that clears cached rows one by one leaves a claim without its row for as long as it runs.
	let (store, _guard) = store_with(ByteSize::from_mib(64));
	let saved: Vec<u64> = (1..=SAVED_BUCKETS).map(|bucket| (bucket << 16) | 7).collect();
	commit(&store, &saved.iter().map(|row| (*row, Some("old".into()))).collect::<Vec<_>>(), 1);
	flush(&store, 1);
	for row in &saved {
		assert_eq!(
			scan_row(&store, *row, 1).as_deref(),
			Some("old"),
			"row {row} must be cached before the commit"
		);
	}

	let mut changes: Vec<(u64, Option<String>)> = (1..=FULL_BUCKETS)
		.flat_map(|bucket| (0..=u16::MAX as u64).map(move |n| ((bucket << 16) | n, Some("new".into()))))
		.collect();
	changes.extend(saved.iter().skip(FULL_BUCKETS as usize).map(|row| (*row, Some("new".into()))));

	let running = AtomicUsize::new(1);
	let scans_during_the_commit = scope(|threads| {
		threads.spawn(|| {
			commit(&store, &changes, 2);
			running.store(0, Ordering::SeqCst);
		});
		let mut scans = 0;
		while running.load(Ordering::SeqCst) == 1 {
			for row in &saved {
				assert_eq!(
					scan_row(&store, *row, 1).as_deref(),
					Some("old"),
					"row {row} went missing at version 1"
				);
			}
			scans += 1;
		}
		scans
	});

	assert!(scans_during_the_commit > 1, "no scan ran beside the commit, so the race under test never ran");
	for row in &saved {
		assert_eq!(
			scan_row(&store, *row, 1).as_deref(),
			Some("old"),
			"row {row} at the version before the commit"
		);
		assert_eq!(scan_row(&store, *row, 2).as_deref(), Some("new"), "row {row} at the version of the commit");
	}
}

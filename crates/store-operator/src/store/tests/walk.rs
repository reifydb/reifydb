// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	num::NonZeroU64,
	sync::{
		Arc, OnceLock,
		atomic::{AtomicBool, Ordering},
	},
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	interface::store::{RowLimit, WalkStep},
	key::operator::state::{GroupId, GroupStateKey, KeyspaceMask},
	metrics::scan::{DeadEntries, PageRequests, StoredRowsRead},
};
use reifydb_runtime::{actor::system::ActorSystem, context::clock::Clock};
use reifydb_value::byte_size::ByteSize;

use super::{
	FORGET_KEYSPACE, FlushAfterFirstPage, OP, all, flush, forget_group, forget_range, group_page, insert, key,
	per_group_pages, remove, seed_groups, store_fixture, store_fixture_with, sweep_group, sweep_insert,
	tombstone_wall,
};
use crate::{
	config::{OperatorPersistentConfig, OperatorStoreConfig, ResidentConfig},
	persistent::PersistentTier,
	range::OperatorRangeConfig,
	resident::{Resident, ResidentLimits},
	store::{StandardOperatorStore, next_lsn},
	types::{LayeredPre, OperatorWrite},
};

fn step(entries: u64) -> WalkStep {
	WalkStep::new(NonZeroU64::new(entries).unwrap())
}

fn limit(rows: u64) -> RowLimit {
	RowLimit::new(NonZeroU64::new(rows).unwrap())
}

fn walked(store: &StandardOperatorStore, entries: u64) -> Vec<EncodedKey> {
	store.walk(all(), step(entries)).map(|item| item.unwrap().0.into_encoded()).collect()
}

fn keys(suffixes: impl IntoIterator<Item = u8>) -> Vec<EncodedKey> {
	suffixes.into_iter().map(key).collect()
}

fn wall_fixture(dead: u64) -> (StandardOperatorStore, reifydb_sqlite::SqliteTempPathGuard) {
	let fixture = store_fixture_with(ResidentConfig {
		storage: Resident::with_limits(ResidentLimits {
			budget: ByteSize::from_mib(16),
			entries: dead * 2,
			tombstones: dead * 2,
			dirty_budget: ByteSize::from_mib(16),
			..ResidentLimits::default()
		}),
		..ResidentConfig::default()
	});
	tombstone_wall(&fixture.0, dead);
	fixture
}

fn mixed(store: &StandardOperatorStore) {
	// Rows 1..=9 stored, 2 and 5 and 9 deleted in memory, 10..=12 only in memory.
	let stored: Vec<OperatorWrite> = (1..=9).map(|suffix| insert(suffix, "stored")).collect();
	store.apply_batch_with_checkpoints(&stored, &[], &[], Some(next_lsn())).unwrap();
	flush(store);
	let hidden: Vec<OperatorWrite> = [2, 5, 9].into_iter().map(|suffix| remove(store, suffix)).collect();
	store.apply_batch_with_checkpoints(&hidden, &[], &[], Some(next_lsn())).unwrap();
	let fresh: Vec<OperatorWrite> = (10..=12).map(|suffix| insert(suffix, "fresh")).collect();
	store.apply_batch_with_checkpoints(&fresh, &[], &[], Some(next_lsn())).unwrap();
}

#[test]
fn a_walk_answers_with_every_live_row_in_key_order_at_any_step() {
	// A cursor that moves by rows instead of entries drops or repeats a row at a refill boundary.
	let (store, _guard) = store_fixture();
	mixed(&store);
	let expected = keys([1, 3, 4, 6, 7, 8, 10, 11, 12]);

	for entries in [1, 2, 3, 5, 1024] {
		assert_eq!(walked(&store, entries), expected, "a walk step of {entries} must not change the answer");
	}
}

#[test]
fn a_walk_crosses_a_dead_run_exactly_once() {
	// Without a cursor on the last entry walked, each refill walks the dead run again from the last live row.
	let dead = 512;
	let (store, _guard) = wall_fixture(dead);
	let behind = sweep_insert(forget_group(), FORGET_KEYSPACE, dead + 7, "live");
	store.apply_batch_with_checkpoints(&[behind], &[], &[], Some(next_lsn())).unwrap();

	let walked_dead = DeadEntries::sample();
	let rows: Vec<_> = store.walk(forget_range(), step(8)).map(|item| item.unwrap()).collect();

	assert_eq!(rows.len(), 1, "the one live row behind the dead run must be found");
	assert_eq!(walked_dead.since(), dead, "every dead entry must be walked once, never again");
}

#[test]
fn a_walk_over_an_all_dead_range_ends_empty_in_a_handful_of_requests() {
	// A fetch that never grows crosses a dead run in as many store requests as it holds entries.
	let dead = 4096;
	let (store, _guard) = wall_fixture(dead);

	let pages = PageRequests::sample();
	let first = store.walk(forget_range(), step(1024)).next();

	assert!(first.is_none(), "every entry is dead, so the walk must end without a row");
	assert!(
		pages.since() < 40,
		"a growing fetch must cross {dead} dead entries in few requests, not {}",
		pages.since()
	);
}

#[test]
fn a_walk_for_one_row_over_a_live_head_reads_a_handful_of_stored_rows() {
	// A find that fetches a full page pays for a thousand rows to return one.
	let (store, _guard) = store_fixture();
	let live: Vec<OperatorWrite> =
		(0..4096).map(|suffix| sweep_insert(forget_group(), FORGET_KEYSPACE, suffix, "armed")).collect();
	store.apply_batch_with_checkpoints(&live, &[], &[], Some(next_lsn())).unwrap();
	flush(&store);

	let rows = StoredRowsRead::sample();
	let first = store.walk(forget_range(), step(1024)).next();

	assert!(first.is_some_and(|item| item.is_ok()), "the walk must return the first live row");
	assert!(rows.since() <= 5, "one row over a live head must read a handful of stored rows, not {}", rows.since());
}

#[test]
fn a_walk_over_many_live_rows_grows_its_fetch_to_the_step() {
	// A fetch that grows only on dead entries reads a long live range two rows per store request.
	let (store, _guard) = store_fixture();
	let live: Vec<OperatorWrite> =
		(0..4096).map(|suffix| sweep_insert(forget_group(), FORGET_KEYSPACE, suffix, "armed")).collect();
	store.apply_batch_with_checkpoints(&live, &[], &[], Some(next_lsn())).unwrap();
	flush(&store);

	let pages = PageRequests::sample();
	let rows = store.walk(forget_range(), step(1024)).count();

	assert_eq!(rows, 4096, "the walk must return every live row");
	assert!(pages.since() < 64, "4096 live rows at a step of 1024 must take few requests, not {}", pages.since());
}

#[test]
fn a_walk_keeps_every_row_when_a_flush_lands_between_its_refills() {
	// Rows kept from before a flush can bring back a row the flush deleted, or skip one it moved.
	let hook = Arc::new(FlushAfterFirstPage {
		resident: OnceLock::new(),
		fired: AtomicBool::new(false),
	});
	let store = StandardOperatorStore::new(OperatorStoreConfig {
		resident: ResidentConfig {
			storage: Resident::with_limits(ResidentLimits {
				budget: ByteSize::from_bytes(1),
				..ResidentLimits::default()
			}),
			..ResidentConfig::default()
		},
		persistent: Some(OperatorPersistentConfig::opened(PersistentTier::testing(hook.clone()))),
		range: Some(OperatorRangeConfig::testing()),
		spawner: ActorSystem::testing(Clock::testing()).spawner(),
	});
	let stored: Vec<OperatorWrite> = (1..=8).map(|suffix| insert(suffix, "stored")).collect();
	store.apply_batch_with_checkpoints(&stored, &[], &[], Some(next_lsn())).unwrap();
	flush(&store);
	while store.resident.evict_to_capacity().0 > 0 {}
	let hidden: Vec<OperatorWrite> = [1, 2].into_iter().map(|suffix| remove(&store, suffix)).collect();
	store.apply_batch_with_checkpoints(&hidden, &[], &[], Some(next_lsn())).unwrap();
	let _ = hook.resident.set(store.resident.clone());

	let rows = walked(&store, 2);

	assert!(hook.fired.load(Ordering::SeqCst), "the flush must land inside the walk, otherwise nothing is raced");
	assert_eq!(rows, keys(3..=8), "the walk must return each surviving row once, in order");
}

#[test]
fn a_page_answers_more_only_when_a_live_row_follows_it() {
	// A page that fetches exactly its limit cannot tell a full range from one with a row left over.
	let (store, _guard) = store_fixture();
	let stored: Vec<OperatorWrite> = (1..=5).map(|suffix| insert(suffix, "stored")).collect();
	store.apply_batch_with_checkpoints(&stored, &[], &[], Some(next_lsn())).unwrap();
	flush(&store);

	let exact = store.pages(all(), limit(5)).unwrap();
	let short = store.pages(all(), limit(4)).unwrap();

	assert_eq!((exact.items.len(), exact.has_more), (5, false), "five rows at a limit of five leave nothing");
	assert_eq!((short.items.len(), short.has_more), (4, true), "five rows at a limit of four leave one");

	let hidden = remove(&store, 5);
	store.apply_batch_with_checkpoints(&[hidden], &[], &[], Some(next_lsn())).unwrap();
	let dead_tail = store.pages(all(), limit(4)).unwrap();

	assert_eq!(
		(dead_tail.items.len(), dead_tail.has_more),
		(4, false),
		"a dead entry behind the page is not more work"
	);
}

#[test]
fn a_page_answers_with_the_first_rows_of_the_walk() {
	// The two reads share one merge; a page that orders or hides differently feeds callers a different set.
	let (store, _guard) = store_fixture();
	mixed(&store);
	let expected = walked(&store, 1024);

	for rows in [1, 2, 4, 9, 64] {
		let page = store.pages(all(), limit(rows)).unwrap();
		let got: Vec<EncodedKey> = page.items.into_iter().map(|(key, _)| key.into_encoded()).collect();
		let cut = (rows as usize).min(expected.len());
		assert_eq!(got, expected[..cut], "a page of {rows} must be the walk's first {cut} rows");
		assert_eq!(
			page.has_more,
			expected.len() > rows as usize,
			"a page of {rows} must say whether rows remain"
		);
	}
}

#[test]
fn a_page_keeps_every_row_when_a_flush_lands_between_its_stored_fetches() {
	// A flush that deletes a stored row mid page must not let the page count that row or lose its neighbour.
	let hook = Arc::new(FlushAfterFirstPage {
		resident: OnceLock::new(),
		fired: AtomicBool::new(false),
	});
	let store = StandardOperatorStore::new(OperatorStoreConfig {
		resident: ResidentConfig {
			storage: Resident::with_limits(ResidentLimits {
				budget: ByteSize::from_bytes(1),
				..ResidentLimits::default()
			}),
			..ResidentConfig::default()
		},
		persistent: Some(OperatorPersistentConfig::opened(PersistentTier::testing(hook.clone()))),
		range: Some(OperatorRangeConfig::testing()),
		spawner: ActorSystem::testing(Clock::testing()).spawner(),
	});
	let stored: Vec<OperatorWrite> = (1..=8).map(|suffix| insert(suffix, "stored")).collect();
	store.apply_batch_with_checkpoints(&stored, &[], &[], Some(next_lsn())).unwrap();
	flush(&store);
	while store.resident.evict_to_capacity().0 > 0 {}
	let hidden: Vec<OperatorWrite> = [1, 2].into_iter().map(|suffix| remove(&store, suffix)).collect();
	store.apply_batch_with_checkpoints(&hidden, &[], &[], Some(next_lsn())).unwrap();
	let _ = hook.resident.set(store.resident.clone());

	let page = store.pages(all(), limit(2)).unwrap();

	assert!(hook.fired.load(Ordering::SeqCst), "the flush must land inside the page, otherwise nothing is raced");
	let got: Vec<EncodedKey> = page.items.into_iter().map(|(key, _)| key.into_encoded()).collect();
	assert_eq!(got, keys(3..=4), "the page must hold the first two surviving rows");
	assert!(page.has_more, "four more rows survive behind the page");
}

fn group_rows(store: &StandardOperatorStore, groups: &[GroupId], rows: u64) -> (Vec<EncodedKey>, bool) {
	let page = store.group_pages(OP, groups, limit(rows), KeyspaceMask::all()).unwrap();
	(page.items.into_iter().map(|(key, _)| key.into_encoded()).collect(), page.has_more)
}

fn hide(store: &StandardOperatorStore, doomed: &[GroupStateKey]) {
	let sizes = store.state_get(OP, doomed).unwrap();
	let removes: Vec<OperatorWrite> = doomed
		.iter()
		.zip(sizes)
		.map(|(key, row)| OperatorWrite::Remove {
			operator: OP,
			key: key.clone(),
			pre: row.map_or(LayeredPre::Absent, |row| {
				LayeredPre::Present(ByteSize::from_bytes(row.bytes().len() as u64))
			}),
		})
		.collect();
	store.apply_batch_with_checkpoints(&removes, &[], &[], Some(next_lsn())).unwrap();
}

#[test]
fn a_group_page_read_answers_with_the_first_rows_of_the_group_union_at_any_limit() {
	// A stored cursor that drops the group part of its key skips or repeats rows at a group boundary.
	let (store, _guard) = store_fixture();
	let groups = [sweep_group(11), sweep_group(22), sweep_group(33)];
	seed_groups(&store, &groups);
	flush(&store);
	let all_rows: Vec<GroupStateKey> = group_page(&store, &groups).into_iter().map(|(key, _)| key).collect();
	hide(&store, &[all_rows[1].clone(), all_rows[4].clone(), all_rows[5].clone()]);
	let expected: Vec<EncodedKey> =
		per_group_pages(&store, &groups).into_iter().map(|(key, _)| key.into_encoded()).collect();
	assert_eq!(expected.len(), 9, "twelve stored rows less three hidden ones");

	for rows in [1, 2, 3, 4, 5, 8, 9, 64] {
		let (got, more) = group_rows(&store, &groups, rows);
		let cut = (rows as usize).min(expected.len());
		assert_eq!(got, expected[..cut], "a group read of {rows} must be the first {cut} rows of the union");
		assert_eq!(more, expected.len() > rows as usize, "a group read of {rows} must say whether rows remain");
	}
}

#[test]
fn a_group_page_read_never_reads_a_stored_row_again_behind_a_dead_run() {
	// A stored fetch that restarts from the bottom reads every row before the dead run again on each trip.
	let (store, _guard) = store_fixture();
	let groups = [sweep_group(11), sweep_group(22), sweep_group(33)];
	seed_groups(&store, &groups);
	flush(&store);
	let all_rows: Vec<GroupStateKey> = group_page(&store, &groups).into_iter().map(|(key, _)| key).collect();
	hide(&store, &all_rows[..6]);

	let stored = StoredRowsRead::sample();
	let (got, more) = group_rows(&store, &groups, 2);

	let expected: Vec<EncodedKey> = all_rows[6..8].iter().map(|key| key.as_encoded().clone()).collect();
	assert_eq!(got, expected, "the read must return the first two rows behind the dead run");
	assert!(more, "four rows survive behind the page");
	assert!(stored.since() <= 12, "twelve stored rows exist, so the read must not fetch {}", stored.since());
}

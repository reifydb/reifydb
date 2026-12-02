// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	num::NonZeroU64,
	sync::{
		Arc, OnceLock,
		atomic::{AtomicBool, AtomicU64, Ordering},
	},
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	interface::{
		catalog::flow::OperatorId,
		store::{RowLimit, WalkStep},
	},
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
	metrics::scan::{DeadEntries, MemoryRowsRead, PageRequests, StoredRowsRead},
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
	error::StoreOperatorError,
	persistent::{
		PersistentTier,
		testing::{PersistentHooks, ReadOutcome},
	},
	range::OperatorRangeConfig,
	resident::{Resident, ResidentLimits},
	store::{StandardOperatorStore, tests::next_lsn},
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
	let (store, _guard) = stored_groups_fixture();
	let groups = [sweep_group(11), sweep_group(22), sweep_group(33)];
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
	let (store, _guard) = stored_groups_fixture();
	let groups = [sweep_group(11), sweep_group(22), sweep_group(33)];
	let all_rows: Vec<GroupStateKey> = group_page(&store, &groups).into_iter().map(|(key, _)| key).collect();
	hide(&store, &all_rows[..6]);

	let stored = StoredRowsRead::sample();
	let (got, more) = group_rows(&store, &groups, 2);

	let expected: Vec<EncodedKey> = all_rows[6..8].iter().map(|key| key.as_encoded().clone()).collect();
	assert_eq!(got, expected, "the read must return the first two rows behind the dead run");
	assert!(more, "four rows survive behind the page");
	assert!(stored.since() <= 12, "twelve stored rows exist, so the read must not fetch {}", stored.since());
}

fn evicting_store(hooks: Arc<dyn PersistentHooks>) -> StandardOperatorStore {
	StandardOperatorStore::new(OperatorStoreConfig {
		resident: ResidentConfig {
			storage: Resident::with_limits(ResidentLimits {
				budget: ByteSize::from_bytes(1),
				..ResidentLimits::default()
			}),
			..ResidentConfig::default()
		},
		persistent: Some(OperatorPersistentConfig::opened(PersistentTier::testing(hooks))),
		range: Some(OperatorRangeConfig::testing()),
		spawner: ActorSystem::testing(Clock::testing()).spawner(),
	})
}

fn stored_only(store: &StandardOperatorStore, suffixes: impl IntoIterator<Item = u8>) {
	let stored: Vec<OperatorWrite> = suffixes.into_iter().map(|suffix| insert(suffix, "stored")).collect();
	store.apply_batch_with_checkpoints(&stored, &[], &[], Some(next_lsn())).unwrap();
	flush(store);
	while store.resident.evict_to_capacity().0 > 0 {}
}

fn stored_groups_fixture() -> (StandardOperatorStore, reifydb_sqlite::SqliteTempPathGuard) {
	let fixture = store_fixture_with(ResidentConfig {
		storage: Resident::with_limits(ResidentLimits {
			budget: ByteSize::from_bytes(1),
			..ResidentLimits::default()
		}),
		..ResidentConfig::default()
	});
	seed_groups(&fixture.0, &[sweep_group(11), sweep_group(22), sweep_group(33)]);
	flush(&fixture.0);
	while fixture.0.resident.evict_to_capacity().0 > 0 {}
	fixture
}

struct FailAfterFirstPage {
	pages: AtomicU64,
}

impl PersistentHooks for FailAfterFirstPage {
	fn on_page(&self, _operator: OperatorId, _len: usize) -> ReadOutcome {
		match self.pages.fetch_add(1, Ordering::SeqCst) {
			0 => ReadOutcome::Clean,
			_ => ReadOutcome::Err(StoreOperatorError::Backend {
				message: "the device failed".to_string(),
			}),
		}
	}
}

#[test]
fn a_walk_hands_out_a_stored_read_error_once_and_then_ends() {
	// A walk that goes on after an error continues from a cursor the failed refill never moved, or loops on it.
	let hook = Arc::new(FailAfterFirstPage {
		pages: AtomicU64::new(0),
	});
	let store = evicting_store(hook.clone());
	stored_only(&store, 1..=8);
	hook.pages.store(0, Ordering::SeqCst);

	let mut walk = store.walk(all(), step(2));
	let before: Vec<EncodedKey> = walk.by_ref().take(2).map(|item| item.unwrap().0.into_encoded()).collect();
	let failed = walk.next();
	let after = walk.take(8).count();

	assert_eq!(before, keys(1..=2), "the rows of the refill that worked must still come out");
	assert!(matches!(failed, Some(Err(StoreOperatorError::Backend { .. }))), "the failed refill must surface");
	assert_eq!(after, 0, "a walk must end at its first error, it handed out {after} more items");
}

#[test]
fn a_walk_sees_writes_ahead_of_its_place_and_never_goes_back_for_one_behind_it() {
	// A walk that reads from a snapshot misses the write ahead; one that restarts hands out the row behind.
	let (store, _guard) = store_fixture();
	stored_only(&store, 1..=8);

	let mut walk = store.walk(all(), step(2));
	let mut rows: Vec<EncodedKey> = walk.by_ref().take(2).map(|item| item.unwrap().0.into_encoded()).collect();
	let behind = insert(0, "behind");
	let ahead = insert(20, "ahead");
	let gone = remove(&store, 5);
	store.apply_batch_with_checkpoints(&[behind, ahead, gone], &[], &[], Some(next_lsn())).unwrap();
	rows.extend(walk.map(|item| item.unwrap().0.into_encoded()));

	assert_eq!(rows, keys([1, 2, 3, 4, 6, 7, 8, 20]), "each refill must read the store as it is then");
}

#[test]
fn a_walk_over_a_range_read_before_hides_a_row_deleted_and_flushed_since() {
	// A stored source that answers from what an earlier read kept brings a deleted row back.
	let (store, _guard) = store_fixture();
	stored_only(&store, 1..=9);
	assert_eq!(walked(&store, 1024), keys(1..=9), "the first walk must see every stored row");
	let gone = remove(&store, 4);
	store.apply_batch_with_checkpoints(&[gone, insert(10, "fresh")], &[], &[], Some(next_lsn())).unwrap();
	flush(&store);
	while store.resident.evict_to_capacity().0 > 0 {}

	for entries in [1, 2, 3, 1024] {
		assert_eq!(
			walked(&store, entries),
			keys([1, 2, 3, 5, 6, 7, 8, 9, 10]),
			"a walk step of {entries} over a range read before must match the store"
		);
	}
}

#[test]
fn a_dropped_operator_hides_its_stored_rows_from_every_read_and_shows_rows_written_since() {
	// A read that loses the drop mark on a refill brings back rows of the operator that was dropped.
	let (store, _guard) = store_fixture();
	let groups = [super::group()];
	stored_only(&store, 1..=9);
	store.drop_operator(OP).unwrap();
	store.apply_batch_with_checkpoints(&[insert(20, "reborn")], &[], &[], Some(next_lsn())).unwrap();

	for entries in [1, 2, 1024] {
		assert_eq!(walked(&store, entries), keys([20]), "a walk step of {entries} must skip the dropped rows");
	}
	let page = store.pages(all(), limit(4)).unwrap();
	let paged: Vec<EncodedKey> = page.items.into_iter().map(|(key, _)| key.into_encoded()).collect();
	assert_eq!(paged, keys([20]), "a page must skip the dropped rows");
	assert!(!page.has_more, "a dropped stored row must never count as more");
	assert_eq!(group_rows(&store, &groups, 4), (keys([20]), false), "a group read must skip the dropped rows");
}

#[test]
fn a_page_wider_than_one_stored_fetch_answers_with_the_first_rows_of_the_walk() {
	// A page that stops merging at its first stored fetch returns a short page and still says more.
	let (store, _guard) = store_fixture();
	let group = sweep_group(77);
	let range = reifydb_core::key::operator::state::range::keyspace_range(OP, group, KeyspaceId::JOIN_LEFT);
	let stored: Vec<OperatorWrite> =
		(0..1400u64).map(|suffix| sweep_insert(group, KeyspaceId::JOIN_LEFT, suffix, "stored")).collect();
	store.apply_batch_with_checkpoints(&stored, &[], &[], Some(next_lsn())).unwrap();
	flush(&store);
	let doomed: Vec<GroupStateKey> = [3u64, 700, 1023, 1024, 1300]
		.into_iter()
		.map(|suffix| GroupStateKey::bound_unchecked(super::sweep_key(group, KeyspaceId::JOIN_LEFT, suffix)))
		.collect();
	hide(&store, &doomed);
	let fresh: Vec<OperatorWrite> =
		(1400..1500u64).map(|suffix| sweep_insert(group, KeyspaceId::JOIN_LEFT, suffix, "fresh")).collect();
	store.apply_batch_with_checkpoints(&fresh, &[], &[], Some(next_lsn())).unwrap();
	let expected: Vec<EncodedKey> =
		store.walk(range.clone(), step(7)).map(|item| item.unwrap().0.into_encoded()).collect();
	assert_eq!(expected.len(), 1495, "1500 rows less the five hidden ones");

	for rows in [1023u64, 1024, 1025, 1200, 1494, 1495, 1496, 4000] {
		let page = store.pages(range.clone(), limit(rows)).unwrap();
		let cut = (rows as usize).min(expected.len());
		let got: Vec<EncodedKey> = page.items.into_iter().map(|(key, _)| key.into_encoded()).collect();
		assert_eq!(got.len(), cut, "a page of {rows} must hold {cut} rows");
		assert_eq!(got, expected[..cut], "a page of {rows} must be the first {cut} rows of the walk");
		assert_eq!(
			page.has_more,
			expected.len() > rows as usize,
			"a page of {rows} must say whether rows remain"
		);
	}
}

#[test]
fn a_group_page_read_behind_a_dead_run_keeps_to_the_keyspaces_its_mask_selects() {
	// A stored cursor read that forgets the mask hands out rows of a keyspace the caller did not ask for.
	let (store, _guard) = stored_groups_fixture();
	let groups = [sweep_group(11), sweep_group(22), sweep_group(33)];
	let right: Vec<GroupStateKey> = group_page(&store, &groups)
		.into_iter()
		.map(|(key, _)| key)
		.filter(|key| key.keyspace() == Some(KeyspaceId::JOIN_RIGHT))
		.collect();
	assert_eq!(right.len(), 6, "three groups of two rows in the masked keyspace");
	hide(&store, &right[..3]);

	let page = store.group_pages(OP, &groups, limit(2), KeyspaceMask::of([KeyspaceId::JOIN_RIGHT])).unwrap();

	let got: Vec<EncodedKey> = page.items.into_iter().map(|(key, _)| key.into_encoded()).collect();
	let expected: Vec<EncodedKey> = right[3..5].iter().map(|key| key.as_encoded().clone()).collect();
	assert_eq!(got, expected, "the read must return the first two masked rows behind the dead run");
	assert!(page.has_more, "one masked row survives behind the page");
}

#[test]
fn a_group_page_read_steps_into_the_next_group_when_its_cursor_is_a_groups_last_row() {
	// A stored cursor on the last row of a group that reads only the rest of that group ends the read early.
	let (store, _guard) = stored_groups_fixture();
	let groups = [sweep_group(11), sweep_group(22), sweep_group(33)];
	let all_rows: Vec<GroupStateKey> = group_page(&store, &groups).into_iter().map(|(key, _)| key).collect();
	hide(&store, &all_rows[..4]);

	for rows in [1u64, 3] {
		let (got, more) = group_rows(&store, &groups, rows);
		let expected: Vec<EncodedKey> =
			all_rows[4..4 + rows as usize].iter().map(|key| key.as_encoded().clone()).collect();
		assert_eq!(got, expected, "a group read of {rows} must start at the first row of the second group");
		assert!(more, "rows of the second and third group survive behind the page");
	}
}

#[test]
fn a_walk_over_a_range_the_cache_holds_reads_no_stored_row_and_counts_its_rows_as_memory() {
	// A walk whose refills never fill the range cache pays the stored read again on every pass.
	let (store, _guard) = store_fixture_with(ResidentConfig {
		storage: Resident::with_limits(ResidentLimits {
			budget: ByteSize::from_bytes(1),
			..ResidentLimits::default()
		}),
		..ResidentConfig::default()
	});
	stored_only(&store, 1..=9);
	let cold = StoredRowsRead::sample();
	assert_eq!(walked(&store, 1024), keys(1..=9), "the cold walk must see every stored row");
	assert!(cold.since() >= 9, "the cold walk must read the stored rows, it read {}", cold.since());

	for entries in [1, 2, 1024] {
		let stored = StoredRowsRead::sample();
		let memory = MemoryRowsRead::sample();
		let rows = walked(&store, entries);

		assert_eq!(rows, keys(1..=9), "a warm walk step of {entries} must not change the answer");
		assert_eq!(stored.since(), 0, "a warm walk step of {entries} must not read storage");
		assert!(memory.since() >= 9, "a warm walk step of {entries} counted {} memory rows", memory.since());
	}
}

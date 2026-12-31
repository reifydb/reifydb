// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound, ptr::null_mut, slice::from_ref, sync::Arc, thread};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::bytes::{SHAPE_HEADER_SIZE, write_storage_time},
};
use reifydb_core::interface::store::EntryLayout;
use reifydb_model::{
	interface::{
		catalog::{
			id::{buffer::SeriesId, object::TableId},
			storage::StorageId,
		},
		store::cursor::Cursor,
	},
	key::{
		any::TaggedKey,
		row::{RowKey, RowKeyRange, partitioned::PartitionedRowKey},
		series::{
			SeriesRowKey, SeriesRowKeyRange, StorageSeriesKey,
			partitioned::{
				PartitionedSeriesRowKey, PartitionedSeriesRowKeyRange, StoragePartitionedSeriesKey,
			},
		},
	},
	metrics::scan::{DeadEntries, StoredRowsRead},
};
use reifydb_runtime::{
	context::{RuntimeContext, transaction::TransactionContext},
	shutdown::Shutdown,
};
use reifydb_store_commit::{MultiVersionScope, RangeBatch, RangeCursor, RangeStop, VersionedGetResult};
use reifydb_value::{
	util::cowvec::CowVec,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};
use rusqlite::ffi::{SQLITE_STMTSTATUS_REPREPARE, SQLITE_STMTSTATUS_VM_STEP, sqlite3_next_stmt, sqlite3_stmt_status};

use super::*;
use crate::tier::{
	TierStorage,
	persistent::{NarrowRangeRequest, sqlite::query::build_expired_keys_sql},
};

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn table() -> EntryKind {
	EntryKind::Source(StorageId::Table(TableId::persistent(1)), EntryLayout::Row)
}

fn key(n: u64) -> EncodedKey {
	RowKey::encoded(StorageId::Table(TableId::persistent(1)), RowNumber(n))
}

fn row_cursor(n: u64) -> TaggedKey {
	TaggedKey::from(RowKey::new(StorageId::Table(TableId::persistent(1)), RowNumber(n)))
}

fn row(payload: &[u8]) -> CowVec<u8> {
	CowVec::new(payload.to_vec())
}

fn stamped(nanos: u64) -> CowVec<u8> {
	// Expiry reads #time, so the fixture must stamp that slot and its flag.
	let mut bytes = vec![0u8; SHAPE_HEADER_SIZE];
	write_storage_time(&mut bytes, DateTime::from_nanos(nanos as i64));
	CowVec::new(bytes)
}

fn at(nanos: i64) -> DateTime {
	DateTime::from_nanos(nanos)
}

fn stored_rows(s: &SqlitePersistentStorage, kind: EntryKind) -> i64 {
	// Counts the table itself, otherwise a dead row that every read path hides would go unnoticed.
	let guard = s.inner.conn.lock();
	let conn = guard.as_ref().expect("write connection is present");
	conn.query_row(&format!("SELECT COUNT(*) FROM \"{}\"", current_table_name(kind)), [], |row| row.get(0)).unwrap()
}

fn expired_at(s: &SqlitePersistentStorage, kind: EntryKind, floor: i64) -> Vec<u64> {
	s.expired_keys(kind, at(floor), None, 100)
		.unwrap()
		.into_iter()
		.map(|(key, _)| RowKey::decode(&key).unwrap().row.0)
		.collect()
}

fn partitioned_expired_at(s: &SqlitePersistentStorage, kind: EntryKind, floor: i64) -> Vec<u64> {
	s.expired_keys(kind, at(floor), None, 100)
		.unwrap()
		.into_iter()
		.map(|(key, _)| PartitionedRowKey::decode(&key).unwrap().row.0)
		.collect()
}

fn visible(s: &SqlitePersistentStorage, k: &EncodedKey) -> bool {
	s.get(&system_ctx(), table(), from_ref(&k.as_slice()), CommitVersion(u64::MAX))
		.unwrap()
		.remove(0)
		.value()
		.is_some()
}

#[test]
fn a_range_does_not_fetch_deleted_rows_because_the_delete_removed_them() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let mut writes = Vec::new();
	for i in 1..=50u64 {
		writes.push((key(i), Some(row(b"doomed"))));
	}
	s.set(CommitVersion(1), HashMap::from([(table(), writes)])).unwrap();
	let mut deletes = Vec::new();
	for i in 1..=50u64 {
		deletes.push((key(i), None));
	}
	s.set(CommitVersion(2), HashMap::from([(table(), deletes)])).unwrap();
	s.set(CommitVersion(3), HashMap::from([(table(), vec![(key(200), Some(row(b"alive")))])])).unwrap();
	assert_eq!(
		stored_rows(&s, table()),
		1,
		"the 50 removals must delete their rows outright; rewriting them to a none value \
		 leaves 50 dead rows for every later scan to page through and discard"
	);

	let rows = StoredRowsRead::sample();
	let dead = DeadEntries::sample();
	let mut cursor = RangeCursor::default();
	let batch = s
		.range_next(
			&system_ctx(),
			table(),
			&mut cursor,
			Bound::Unbounded,
			Bound::Unbounded,
			MultiVersionScope::AsOf {
				read: CommitVersion(10),
			},
			1024,
		)
		.unwrap();

	assert_eq!(
		batch.entries.iter().map(|e| e.key.clone()).collect::<Vec<_>>(),
		vec![key(200)],
		"a deleted key must not surface, and the one live row must"
	);
	assert_eq!(rows.since(), 1, "the 50 deleted rows must never cross into Rust");
	assert_eq!(dead.since(), 0);
}

#[test]
fn a_page_the_scope_filter_empties_does_not_end_the_scan() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	s.set(CommitVersion(1), HashMap::from([(table(), vec![(key(1), Some(row(b"a"))), (key(2), Some(row(b"b")))])]))
		.unwrap();
	s.set(CommitVersion(5), HashMap::from([(table(), vec![(key(3), Some(row(b"c"))), (key(4), Some(row(b"d")))])]))
		.unwrap();

	let scope = MultiVersionScope::Between {
		after: CommitVersion(1),
		read: CommitVersion(10),
	};
	let mut cursor = RangeCursor::default();
	let mut seen: Vec<EncodedKey> = Vec::new();
	loop {
		let batch = s
			.range_next(&system_ctx(), table(), &mut cursor, Bound::Unbounded, Bound::Unbounded, scope, 2)
			.unwrap();
		seen.extend(batch.entries.iter().map(|e| e.key.clone()));
		if !batch.has_more {
			break;
		}
	}

	assert_eq!(
		seen,
		vec![key(4), key(3)],
		"rows newer than `after` must survive a page that filtered out entirely"
	);
}

#[test]
fn page_cache_metrics_accumulates_hits_and_misses_across_sweeps() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	s.set(CommitVersion(1), HashMap::from([(table(), vec![(key(1), Some(row(b"a")))])])).unwrap();
	assert!(visible(&s, &key(1)));

	let first = s.page_cache_metrics();
	assert_eq!(
		first.connections_sampled, first.connections_total,
		"an idle pool must have every connection sampled"
	);
	assert!(
		first.hits.as_u64() + first.misses.as_u64() > 0,
		"writing and reading a row must touch the page cache, got {first:?}"
	);
	assert!(first.used.as_bytes() > 0, "connections holding pages must report used bytes");

	assert!(visible(&s, &key(1)));
	let second = s.page_cache_metrics();
	assert!(
		second.hits.as_u64() >= first.hits.as_u64(),
		"hit totals must accumulate, got {} then {}",
		first.hits.as_u64(),
		second.hits.as_u64()
	);
	assert!(
		second.misses.as_u64() >= first.misses.as_u64(),
		"miss totals must accumulate, got {} then {}",
		first.misses.as_u64(),
		second.misses.as_u64()
	);
}
#[test]
fn create_table_leaves_the_version_column_unindexed() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	s.set(CommitVersion(1), HashMap::from([(table(), vec![(key(1), Some(row(b"a")))])])).unwrap();

	let guard = s.inner.conn.lock();
	let conn = guard.as_ref().expect("write connection is present");
	let table_name = s.table_sql(conn, table()).unwrap().table_name.clone();

	let indices: Vec<String> = conn
		.prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = ?1")
		.unwrap()
		.query_map([table_name.as_str()], |r| r.get::<_, String>(0))
		.unwrap()
		.map(|r| r.unwrap())
		.collect();

	assert!(
		!indices.contains(&format!("{table_name}__version")),
		"the bare version index must not be created; it is written on every row and read by no query plan, got {indices:?}"
	);
	assert!(
		!indices.contains(&format!("{table_name}__tombstone")),
		"the tombstone index must not be created; a removal deletes its row outright, so nothing \
		 writes a valueless row for it to index, got {indices:?}"
	);
	assert!(
		!indices.iter().any(|n| n.ends_with("__created_nanos") || n.ends_with("__updated_nanos")),
		"the dropped timestamp indices must not be recreated, got {indices:?}"
	);
}
#[test]
fn a_key_written_again_after_a_removal_comes_back() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	s.set(CommitVersion(2), HashMap::from([(table(), vec![(key(1), None)])])).unwrap();

	s.set(
		CommitVersion(3),
		HashMap::from([(table(), vec![(key(1), Some(row(b"back"))), (key(2), Some(row(b"new")))])]),
	)
	.unwrap();

	assert!(visible(&s, &key(1)), "a fresh write after a removal must land");
	assert!(visible(&s, &key(2)), "an unrelated key in the same batch must land too");
}

#[test]
fn a_chunked_upsert_batch_reports_exactly_the_keys_that_won_their_cas() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();

	let evens: Vec<_> = (0..170u64).step_by(2).map(|i| (key(i), Some(row(b"seed-even")))).collect();
	let odds: Vec<_> = (1..170u64).step_by(2).map(|i| (key(i), Some(row(b"seed-odd")))).collect();
	s.set_collecting_accepted(CommitVersion(200), HashMap::from([(table(), evens)])).unwrap();
	s.set_collecting_accepted(CommitVersion(50), HashMap::from([(table(), odds)])).unwrap();

	let attempt: Vec<_> = (0..170u64).map(|i| (key(i), Some(row(b"attempt")))).collect();
	let accepted = s.set_collecting_accepted(CommitVersion(150), HashMap::from([(table(), attempt)])).unwrap();

	let mut accepted_ids: Vec<u64> = accepted.iter().map(|k| RowKey::decode(k).unwrap().row.0).collect();
	accepted_ids.sort();
	let expected_odds: Vec<u64> = (1..170u64).step_by(2).collect();
	assert_eq!(
		accepted_ids, expected_odds,
		"only the keys whose stored version (50) lost to this batch's version (150) may be reported \
		 accepted"
	);

	for i in (0..170u64).step_by(2) {
		let value = s
			.get(&system_ctx(), table(), from_ref(&key(i).as_slice()), CommitVersion(u64::MAX))
			.unwrap()
			.remove(0)
			.value();
		assert_eq!(
			value.as_ref().map(|v| v.as_slice()),
			Some(&b"seed-even"[..]),
			"key {i} lost its CAS (stored version 200 >= batch version 150) and must be untouched"
		);
	}
	for i in (1..170u64).step_by(2) {
		let value = s
			.get(&system_ctx(), table(), from_ref(&key(i).as_slice()), CommitVersion(u64::MAX))
			.unwrap()
			.remove(0)
			.value();
		assert_eq!(
			value.as_ref().map(|v| v.as_slice()),
			Some(&b"attempt"[..]),
			"key {i} won its CAS (stored version 50 < batch version 150) and must carry this batch's \
			 value"
		);
	}
}

#[test]
fn a_write_below_a_removals_version_still_lands_because_versions_arrive_out_of_order() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	s.set(CommitVersion(5), HashMap::from([(table(), vec![(key(1), None)])])).unwrap();

	s.set(CommitVersion(4), HashMap::from([(table(), vec![(key(1), Some(row(b"earlier")))])])).unwrap();

	assert!(visible(&s, &key(1)), "the row must land: nothing on disk outranks it after the removal");
}

#[test]
fn persist_sweep_errors_when_storage_is_shut_down() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	s.shutdown().unwrap();

	let batches = vec![(CommitVersion(1), HashMap::from([(table(), vec![(key(1), Some(row(b"v")))])]))];

	assert!(
		s.persist_sweep(batches, None).is_err(),
		"a shut-down persistent tier must refuse the sweep loudly so the buffer is not dropped"
	);
}

#[test]
fn expired_keys_returns_rows_below_the_floor_oldest_first() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	s.set(
		CommitVersion(1),
		HashMap::from([(
			table(),
			vec![
				(key(1), Some(stamped(300))),
				(key(2), Some(stamped(100))),
				(key(3), Some(stamped(200))),
				(key(4), Some(stamped(500))),
			],
		)]),
	)
	.unwrap();

	assert_eq!(
		expired_at(&s, table(), 301),
		vec![2, 3, 1],
		"candidates must come back ordered by their own stamp, oldest first, floor exclusive"
	);
	assert_eq!(expired_at(&s, table(), 100), Vec::<u64>::new(), "a floor at the oldest stamp yields nothing");
}

#[test]
fn expired_keys_never_returns_a_tombstone() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	s.set(CommitVersion(1), HashMap::from([(table(), vec![(key(1), Some(stamped(100)))])])).unwrap();
	s.set(CommitVersion(2), HashMap::from([(table(), vec![(key(1), None)])])).unwrap();

	assert_eq!(
		expired_at(&s, table(), 1_001),
		Vec::<u64>::new(),
		"a valueless row must not surface as an expiry candidate"
	);
}

#[test]
fn a_fresh_write_clears_an_earlier_expiry_stamp() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	s.set(CommitVersion(1), HashMap::from([(table(), vec![(key(1), Some(stamped(100)))])])).unwrap();
	assert_eq!(expired_at(&s, table(), 151), vec![1], "precondition: the row starts out expired");

	s.set(CommitVersion(2), HashMap::from([(table(), vec![(key(1), Some(stamped(900)))])])).unwrap();

	assert_eq!(
		expired_at(&s, table(), 151),
		Vec::<u64>::new(),
		"rewriting the row must carry its new stamp into the index, not leave the stale one"
	);
	assert_eq!(expired_at(&s, table(), 901), vec![1], "and the row expires again against the new stamp");
}

#[test]
fn expired_keys_ignores_entries_whose_rows_carry_no_stamp() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	s.set(CommitVersion(1), HashMap::from([(EntryKind::Multi, vec![(key(1), Some(stamped(100)))])])).unwrap();

	assert_eq!(
		expired_at(&s, EntryKind::Multi, 1_001),
		Vec::<u64>::new(),
		"a non-row entry must never produce expiry candidates, whatever its bytes look like"
	);
}

#[test]
fn expired_keys_resumes_from_the_cursor_without_gaps_or_repeats() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	s.set(
		CommitVersion(1),
		HashMap::from([(
			table(),
			vec![(key(1), Some(stamped(100))), (key(2), Some(stamped(100))), (key(3), Some(stamped(200)))],
		)]),
	)
	.unwrap();

	let mut seen = Vec::new();
	let mut cursor: Option<(DateTime, EncodedKey)> = None;
	loop {
		let batch = s
			.expired_keys(table(), at(1_000), cursor.as_ref().map(|(a, k)| (*a, k.as_slice())), 1)
			.unwrap();
		let Some((k, a)) = batch.last().cloned() else {
			break;
		};
		seen.push(RowKey::decode(&k).unwrap().row.0);
		cursor = Some((a, k));
	}

	assert_eq!(
		seen,
		vec![2, 1, 3],
		"threading the cursor must walk every candidate exactly once, in order: rows 1 and 2 share a \
		 stamp, so the key breaks the tie descending, and only then does the later stamp follow"
	);
}

fn series_storage() -> StorageId {
	StorageId::series(SeriesId::persistent(1))
}

fn series_table() -> EntryKind {
	EntryKind::Source(series_storage(), EntryLayout::Series)
}

fn series_key(variant_tag: Option<u8>, key: u64, sequence: u64) -> EncodedKey {
	SeriesRowKey {
		storage: series_storage(),
		variant_tag,
		key,
		sequence,
	}
	.encode()
}

fn partitioned_series_table() -> EntryKind {
	EntryKind::PartitionedSource(series_storage(), EntryLayout::Series)
}

fn partitioned_series_key(partition: u128, key: u64, sequence: u64) -> EncodedKey {
	PartitionedSeriesRowKey::encoded(
		series_storage(),
		Partition::from_encoded(&partition.to_be_bytes()),
		None,
		key,
		sequence,
	)
}

fn resolved_schema(s: &SqlitePersistentStorage, kind: EntryKind) -> SqliteSchema {
	let guard = s.inner.readers.acquire();
	let conn = guard.as_ref().expect("read connection is present");
	s.table_sql(conn, kind).unwrap().schema
}

fn scan_forward(s: &SqlitePersistentStorage, kind: EntryKind, range: &EncodedKeyRange) -> Vec<EncodedKey> {
	let start = match &range.start {
		Bound::Included(k) => Bound::Included(k.as_slice()),
		Bound::Excluded(k) => Bound::Excluded(k.as_slice()),
		Bound::Unbounded => Bound::Unbounded,
	};
	let end = match &range.end {
		Bound::Included(k) => Bound::Included(k.as_slice()),
		Bound::Excluded(k) => Bound::Excluded(k.as_slice()),
		Bound::Unbounded => Bound::Unbounded,
	};
	let mut cursor = RangeCursor::default();
	s.range_next(
		&system_ctx(),
		kind,
		&mut cursor,
		start,
		end,
		MultiVersionScope::AsOf {
			read: CommitVersion(100),
		},
		1024,
	)
	.unwrap()
	.entries
	.into_iter()
	.map(|e| e.key)
	.collect()
}

#[test]
fn a_fresh_series_table_is_created_narrow_and_serves_every_read_path() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = series_table();
	s.set(
		CommitVersion(1),
		HashMap::from([(
			t,
			vec![
				(series_key(None, 10, 0), Some(stamped(100))),
				(series_key(Some(3), 10, 1), Some(stamped(200))),
				(series_key(Some(3), 20, 0), Some(stamped(300))),
			],
		)]),
	)
	.unwrap();

	assert_eq!(resolved_schema(&s, t), SqliteSchema::Series);
	assert_eq!(stored_rows(&s, t), 3);

	let got = s
		.get(&system_ctx(), t, from_ref(&series_key(Some(3), 20, 0).as_slice()), CommitVersion(10))
		.unwrap()
		.remove(0);
	assert!(matches!(got, VersionedGetResult::Value { .. }), "a narrow series row must be readable by key");

	let keys = [series_key(Some(3), 10, 1), series_key(None, 10, 0), series_key(Some(9), 1, 1)];
	let refs: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();
	let many = s.get(&system_ctx(), t, &refs, CommitVersion(10)).unwrap();
	assert!(matches!(many[0], VersionedGetResult::Value { .. }));
	assert!(matches!(many[1], VersionedGetResult::Value { .. }));
	assert!(
		matches!(many[2], VersionedGetResult::NotFound),
		"a key that was never written must not be answered out of another row"
	);

	let scanned = scan_forward(&s, t, &SeriesRowKeyRange::full_scan(series_storage(), None).encode());
	assert_eq!(
		scanned,
		vec![series_key(Some(3), 20, 0), series_key(Some(3), 10, 1), series_key(None, 10, 0)],
		"a narrow scan must reproduce the encoded key order: tag ascending, then key and sequence \
		 descending, with the untagged rows last"
	);

	let current: Vec<EncodedKey> = s.current_key_slice(t, None, 100).unwrap();
	assert_eq!(current, scanned, "the current key slice must walk the same order the scan does");

	let expired: Vec<EncodedKey> =
		s.expired_keys(t, at(250), None, 100).unwrap().into_iter().map(|(key, _)| key).collect();
	assert_eq!(
		expired,
		vec![series_key(None, 10, 0), series_key(Some(3), 10, 1)],
		"expiry discovery must return the stamped narrow rows oldest first, decoded back to keys"
	);

	s.set(CommitVersion(2), HashMap::from([(t, vec![(series_key(Some(3), 10, 1), None)])])).unwrap();
	assert_eq!(stored_rows(&s, t), 2, "a removed narrow row must actually leave the table");

	s.set(CommitVersion(3), HashMap::from([(t, vec![(series_key(None, 10, 0), None)])])).unwrap();
	assert!(
		matches!(
			s.get(&system_ctx(), t, from_ref(&series_key(None, 10, 0).as_slice()), CommitVersion(10))
				.unwrap()
				.remove(0),
			VersionedGetResult::NotFound
		),
		"a removal must delete the row the narrow delete names"
	);
	assert_eq!(
		stored_rows(&s, t),
		1,
		"a removal must delete exactly one narrow row, not every row sharing a key column"
	);
	assert_eq!(
		scan_forward(&s, t, &SeriesRowKeyRange::full_scan(series_storage(), None).encode()),
		vec![series_key(Some(3), 20, 0)],
		"the row the removal did not name must survive it"
	);
}

#[test]
fn a_series_batch_larger_than_a_chunk_reports_back_the_keys_it_actually_wrote() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = series_table();
	let written: Vec<EncodedKey> = (0u64..250).map(|n| series_key(Some((n % 4) as u8), n, n % 3)).collect();
	let accepted = s
		.set_collecting_accepted(
			CommitVersion(1),
			HashMap::from([(t, written.iter().map(|k| (k.clone(), Some(row(b"v")))).collect::<Vec<_>>())]),
		)
		.unwrap();

	let mut accepted_sorted = accepted.clone();
	accepted_sorted.sort();
	let mut written_sorted = written.clone();
	written_sorted.sort();
	assert_eq!(accepted_sorted, written_sorted, "every written key must be reported back exactly once");
	assert_eq!(stored_rows(&s, t), 250);

	let removals: Vec<EncodedKey> = written.iter().take(150).cloned().collect();
	let removed = s
		.set_collecting_accepted(
			CommitVersion(2),
			HashMap::from([(t, removals.iter().map(|k| (k.clone(), None)).collect::<Vec<_>>())]),
		)
		.unwrap();
	let mut removed_sorted = removed.clone();
	removed_sorted.sort();
	let mut removals_sorted = removals.clone();
	removals_sorted.sort();
	assert_eq!(removed_sorted, removals_sorted, "every removed key must be reported back exactly once");
	assert_eq!(stored_rows(&s, t), 100);
}

#[test]
fn a_series_cursor_resumes_a_key_walk_and_an_expiry_walk_without_gaps_or_repeats() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = series_table();
	let written: Vec<EncodedKey> = (0u64..12).map(|n| series_key(Some((n % 3) as u8), n, 0)).collect();
	s.set(
		CommitVersion(1),
		HashMap::from([(
			t,
			written.iter().enumerate().map(|(i, k)| (k.clone(), Some(stamped(i as u64 + 1)))).collect(),
		)]),
	)
	.unwrap();

	let mut walked: Vec<EncodedKey> = Vec::new();
	loop {
		let page = s.current_key_slice(t, walked.last(), 5).unwrap();
		if page.is_empty() {
			break;
		}
		walked.extend(page);
	}
	let mut expected = written.clone();
	expected.sort_by_key(|k| k.as_slice().to_vec());
	assert_eq!(walked, expected, "a paged key walk must reach every row once, in encoded key order");

	let mut expired: Vec<EncodedKey> = Vec::new();
	let mut cursor: Option<(DateTime, EncodedKey)> = None;
	loop {
		let page = s
			.expired_keys(t, at(100), cursor.as_ref().map(|(when, key)| (*when, key.as_slice())), 5)
			.unwrap();
		if page.is_empty() {
			break;
		}
		cursor = page.last().map(|(key, when)| (*when, key.clone()));
		expired.extend(page.into_iter().map(|(key, _)| key));
	}
	let mut expired_sorted = expired.clone();
	expired_sorted.sort();
	let mut written_sorted = written.clone();
	written_sorted.sort();
	assert_eq!(expired_sorted, written_sorted, "a paged expiry walk must reach every stamped row exactly once");
}

#[test]
fn a_series_expiry_resume_breaks_a_shared_stamp_tie_on_the_key_columns() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = series_table();
	let written: Vec<EncodedKey> = (0u64..6).map(|n| series_key(Some(1), n, 0)).collect();
	s.set(
		CommitVersion(1),
		HashMap::from([(t, written.iter().map(|k| (k.clone(), Some(stamped(50)))).collect::<Vec<_>>())]),
	)
	.unwrap();

	let mut seen: Vec<EncodedKey> = Vec::new();
	let mut cursor: Option<(DateTime, EncodedKey)> = None;
	for _ in 0..10 {
		let page = s
			.expired_keys(t, at(100), cursor.as_ref().map(|(when, key)| (*when, key.as_slice())), 2)
			.unwrap();
		if page.is_empty() {
			break;
		}
		cursor = page.last().map(|(key, when)| (*when, key.clone()));
		seen.extend(page.into_iter().map(|(key, _)| key));
	}

	let mut expected = written.clone();
	expected.sort_by_key(|k| k.as_slice().to_vec());
	assert_eq!(
		seen, expected,
		"rows sharing one stamp must be walked once each, in encoded key order, across pages"
	);
}

#[test]
fn a_fresh_partitioned_series_table_is_created_narrow_and_keeps_its_partitions_apart() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = partitioned_series_table();
	s.set(
		CommitVersion(1),
		HashMap::from([(
			t,
			vec![
				(partitioned_series_key(1, 10, 0), Some(row(b"a"))),
				(partitioned_series_key(1, 20, 0), Some(row(b"b"))),
				(partitioned_series_key(2, 10, 0), Some(row(b"c"))),
			],
		)]),
	)
	.unwrap();

	assert_eq!(resolved_schema(&s, t), SqliteSchema::PartitionedSeries);

	let all = scan_forward(&s, t, &PartitionedSeriesRowKeyRange::full_scan(series_storage()).encode());
	assert_eq!(all.len(), 3, "a full scan must reach every partition");

	let one = scan_forward(
		&s,
		t,
		&PartitionedSeriesRowKeyRange::partition_range(
			series_storage(),
			Partition::from_encoded(&1u128.to_be_bytes()),
		)
		.encode(),
	);
	assert_eq!(
		one,
		vec![partitioned_series_key(1, 20, 0), partitioned_series_key(1, 10, 0)],
		"a partition range must return exactly its own partition, key descending"
	);

	assert!(
		matches!(
			s.get(
				&system_ctx(),
				t,
				from_ref(&partitioned_series_key(2, 10, 0).as_slice()),
				CommitVersion(10)
			)
			.unwrap()
			.remove(0),
			VersionedGetResult::Value { .. }
		),
		"a partitioned narrow get must find the row under its own partition"
	);
}

#[test]
fn the_typed_series_range_reads_the_same_rows_the_byte_range_does() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = series_table();
	let written: Vec<EncodedKey> = (0u64..8).map(|n| series_key(Some((n % 2) as u8), n, n % 2)).collect();
	s.set(
		CommitVersion(1),
		HashMap::from([(t, written.iter().map(|k| (k.clone(), Some(row(b"v")))).collect::<Vec<_>>())]),
	)
	.unwrap();

	let mut cursor: Cursor<RangeStop, StorageSeriesKey> = Cursor::default();
	let typed = s
		.range_chunk_series(
			&system_ctx(),
			&mut cursor,
			NarrowRangeRequest {
				table: t,
				start: Bound::Unbounded,
				end: Bound::Unbounded,
				scope: MultiVersionScope::AsOf {
					read: CommitVersion(100),
				},
				batch_size: 1024,
				descending: false,
			},
		)
		.unwrap();
	let typed_keys: Vec<EncodedKey> =
		typed.entries.iter().map(|e| e.key.with_storage(series_storage()).encode()).collect();

	assert_eq!(
		typed_keys,
		scan_forward(&s, t, &SeriesRowKeyRange::full_scan(series_storage(), None).encode()),
		"the typed narrow scan and the translated byte scan must agree row for row"
	);
	assert_eq!(typed_keys.len(), written.len());
}

#[test]
fn the_typed_partitioned_series_range_reads_the_same_rows_the_byte_range_does() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = partitioned_series_table();
	let written: Vec<EncodedKey> = (0u64..6).map(|n| partitioned_series_key((n % 2) as u128 + 1, n, 0)).collect();
	s.set(
		CommitVersion(1),
		HashMap::from([(t, written.iter().map(|k| (k.clone(), Some(row(b"v")))).collect::<Vec<_>>())]),
	)
	.unwrap();

	let mut cursor: Cursor<RangeStop, StoragePartitionedSeriesKey> = Cursor::default();
	let typed = s
		.range_chunk_partitioned_series(
			&system_ctx(),
			&mut cursor,
			NarrowRangeRequest {
				table: t,
				start: Bound::Unbounded,
				end: Bound::Unbounded,
				scope: MultiVersionScope::AsOf {
					read: CommitVersion(100),
				},
				batch_size: 1024,
				descending: false,
			},
		)
		.unwrap();
	let typed_keys: Vec<EncodedKey> =
		typed.entries.iter().map(|e| e.key.with_storage(series_storage()).encode()).collect();

	assert_eq!(
		typed_keys,
		scan_forward(&s, t, &PartitionedSeriesRowKeyRange::full_scan(series_storage()).encode()),
		"the typed partitioned scan and the translated byte scan must agree row for row"
	);
	assert_eq!(typed_keys.len(), written.len());
}

#[test]
fn an_existing_blob_series_table_keeps_being_read_and_written_as_a_blob_table() {
	let (s, guard) = SqlitePersistentStorage::in_memory();
	let t = series_table();
	{
		let conn_guard = s.inner.conn.lock();
		let conn = conn_guard.as_ref().expect("write connection is present");
		conn.execute_batch(&build_create_current_sql(&current_table_name(t))).unwrap();
	}

	assert_eq!(
		resolved_schema(&s, t),
		SqliteSchema::Blob,
		"a table already carrying a key BLOB primary key must stay on the blob schema"
	);

	s.set(
		CommitVersion(1),
		HashMap::from([(
			t,
			vec![
				(series_key(None, 10, 0), Some(stamped(100))),
				(series_key(Some(3), 20, 0), Some(stamped(300))),
			],
		)]),
	)
	.unwrap();

	assert_eq!(stored_rows(&s, t), 2, "the write must land in the pre-existing blob table");
	assert!(
		matches!(
			s.get(&system_ctx(), t, from_ref(&series_key(Some(3), 20, 0).as_slice()), CommitVersion(10))
				.unwrap()
				.remove(0),
			VersionedGetResult::Value { .. }
		),
		"a blob series row must still be readable, not silently answered as absent"
	);
	assert_eq!(
		scan_forward(&s, t, &SeriesRowKeyRange::full_scan(series_storage(), None).encode()),
		vec![series_key(Some(3), 20, 0), series_key(None, 10, 0)],
		"a blob series scan must keep returning its rows"
	);
	assert_eq!(
		s.expired_keys(t, at(200), None, 100).unwrap().len(),
		1,
		"expiry discovery must keep working against the blob table"
	);
	s.set(CommitVersion(2), HashMap::from([(t, vec![(series_key(None, 10, 0), None)])])).unwrap();
	assert_eq!(stored_rows(&s, t), 1, "a removal must delete the row from the pre-existing blob table");

	let columns = {
		let conn_guard = s.inner.conn.lock();
		let conn = conn_guard.as_ref().expect("write connection is present");
		read_table_columns(conn, &current_table_name(t)).unwrap()
	};
	assert!(
		columns.iter().all(|(name, _)| name != "variant_tag"),
		"the blob table must never be widened into a narrow one behind the caller's back"
	);
	drop(guard);
}

#[test]
fn a_series_table_whose_layout_the_probe_cannot_place_is_refused_loudly() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = series_table();
	{
		let conn_guard = s.inner.conn.lock();
		let conn = conn_guard.as_ref().expect("write connection is present");
		conn.execute_batch(&format!(
			"CREATE TABLE \"{}\" (key INTEGER PRIMARY KEY, version BLOB NOT NULL, value BLOB, \
			 time INTEGER);",
			current_table_name(t)
		))
		.unwrap();
	}

	let err =
		s.get(&system_ctx(), t, from_ref(&series_key(None, 10, 0).as_slice()), CommitVersion(10)).unwrap_err();
	assert!(
		err.to_string().contains("neither the blob series layout nor the narrow one"),
		"the probe must name what it could not place, got {err}"
	);
}

#[test]
fn row_schema_full_scan_preserves_the_blob_schemas_descending_ascending_order() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = table();
	let mut writes = Vec::new();
	for n in 1u64..=5 {
		writes.push((key(n), Some(row(b"x"))));
	}
	s.set(CommitVersion(1), HashMap::from([(t, writes)])).unwrap();

	let range = RowKey::full_scan(StorageId::Table(TableId::persistent(1))).encode();
	let (start, end) = match (&range.start, &range.end) {
		(Bound::Included(s), Bound::Excluded(e)) => (s.as_slice(), e.as_slice()),
		_ => panic!("expected an included prefix start and an excluded prefix end"),
	};

	let mut cursor = RangeCursor::default();
	let batch = s
		.range_next(
			&system_ctx(),
			t,
			&mut cursor,
			Bound::Included(start),
			Bound::Excluded(end),
			MultiVersionScope::AsOf {
				read: CommitVersion(10),
			},
			1024,
		)
		.unwrap();
	let forward: Vec<u64> = batch.entries.iter().map(|e| RowKey::decode(&e.key).unwrap().row.0).collect();
	assert_eq!(
		forward,
		vec![5, 4, 3, 2, 1],
		"range_next must reproduce the old byte-ascending-is-row-descending order of the BLOB schema"
	);

	let mut cursor2 = RangeCursor::default();
	let batch2 = s
		.range_rev_next(
			&system_ctx(),
			t,
			&mut cursor2,
			Bound::Included(start),
			Bound::Excluded(end),
			MultiVersionScope::AsOf {
				read: CommitVersion(10),
			},
			1024,
		)
		.unwrap();
	let reverse: Vec<u64> = batch2.entries.iter().map(|e| RowKey::decode(&e.key).unwrap().row.0).collect();
	assert_eq!(
		reverse,
		vec![1, 2, 3, 4, 5],
		"range_rev_next must reproduce the old byte-descending-is-row-ascending order of the BLOB schema"
	);
}

#[test]
fn row_schema_scan_range_mixes_a_full_cursor_bound_with_a_prefix_only_end_bound() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = table();
	let mut writes = Vec::new();
	for n in 1u64..=5 {
		writes.push((key(n), Some(row(b"x"))));
	}
	s.set(CommitVersion(1), HashMap::from([(t, writes)])).unwrap();

	let range = RowKeyRange::scan_range(StorageId::Table(TableId::persistent(1)), Some(&row_cursor(4))).encode();
	let (start, end) = match (&range.start, &range.end) {
		(Bound::Excluded(s), Bound::Excluded(e)) => (s.as_slice(), e.as_slice()),
		other => panic!("expected an excluded cursor start and an excluded prefix-only end, got {other:?}"),
	};

	let mut cursor = RangeCursor::default();
	let batch = s
		.range_next(
			&system_ctx(),
			t,
			&mut cursor,
			Bound::Excluded(start),
			Bound::Excluded(end),
			MultiVersionScope::AsOf {
				read: CommitVersion(10),
			},
			1024,
		)
		.unwrap();
	let got: Vec<u64> = batch.entries.iter().map(|e| RowKey::decode(&e.key).unwrap().row.0).collect();
	assert_eq!(
		got,
		vec![3, 2, 1],
		"resuming after row 4 must yield every remaining row, oldest scan order preserved"
	);
}

#[test]
fn row_schema_expired_keys_scan_finds_rows() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	s.set(
		CommitVersion(1),
		HashMap::from([(table(), vec![(key(1), Some(stamped(100))), (key(2), Some(stamped(200)))])]),
	)
	.unwrap();

	assert_eq!(
		expired_at(&s, table(), 150),
		vec![1],
		"the narrow row schema must still surface expiry candidates through its own key column"
	);
}

fn partitioned_table() -> EntryKind {
	EntryKind::PartitionedSource(StorageId::Table(TableId::persistent(2)), EntryLayout::Row)
}

fn partitioned_key(partition: u128, n: u64) -> EncodedKey {
	PartitionedRowKey::encoded(
		StorageId::Table(TableId::persistent(2)),
		Partition::from_encoded(&partition.to_be_bytes()),
		RowNumber(n),
	)
}

fn partitioned_cursor(partition: u128, n: u64) -> TaggedKey {
	TaggedKey::from(PartitionedRowKey::new(
		StorageId::Table(TableId::persistent(2)),
		Partition::from_encoded(&partition.to_be_bytes()),
		RowNumber(n),
	))
}

#[test]
fn partitioned_schema_get_after_insert_is_exact() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let k = partitioned_key(7, 3);
	s.set(CommitVersion(1), HashMap::from([(partitioned_table(), vec![(k.clone(), Some(row(b"v")))])])).unwrap();

	let got = s
		.get(&system_ctx(), partitioned_table(), from_ref(&k.as_slice()), CommitVersion(u64::MAX))
		.unwrap()
		.remove(0);
	assert_eq!(got.value().as_ref().map(|v| v.as_slice()), Some(&b"v"[..]));
}

#[test]
fn partitioned_schema_full_scan_with_both_bounds_prefix_only() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = partitioned_table();
	s.set(
		CommitVersion(1),
		HashMap::from([(
			t,
			vec![
				(partitioned_key(1, 1), Some(row(b"a"))),
				(partitioned_key(1, 2), Some(row(b"b"))),
				(partitioned_key(2, 1), Some(row(b"c"))),
			],
		)]),
	)
	.unwrap();

	let range = PartitionedRowKey::full_scan(StorageId::Table(TableId::persistent(2))).encode();
	let (start, end) = match (&range.start, &range.end) {
		(Bound::Included(s), Bound::Excluded(e)) => (s.as_slice(), e.as_slice()),
		other => panic!("expected an included prefix start and an excluded prefix end, got {other:?}"),
	};

	let mut cursor = RangeCursor::default();
	let batch = s
		.range_next(
			&system_ctx(),
			t,
			&mut cursor,
			Bound::Included(start),
			Bound::Excluded(end),
			MultiVersionScope::AsOf {
				read: CommitVersion(10),
			},
			1024,
		)
		.unwrap();
	assert_eq!(batch.entries.len(), 3, "a full-table scan across partitions must reach every row");
}

#[test]
fn partitioned_schema_scan_range_mixes_a_full_cursor_bound_with_a_prefix_only_end_bound() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = partitioned_table();
	s.set(
		CommitVersion(1),
		HashMap::from([(
			t,
			vec![
				(partitioned_key(1, 1), Some(row(b"a"))),
				(partitioned_key(1, 2), Some(row(b"b"))),
				(partitioned_key(2, 1), Some(row(b"c"))),
			],
		)]),
	)
	.unwrap();

	let range = PartitionedRowKey::scan_range(
		StorageId::Table(TableId::persistent(2)),
		Some(&partitioned_cursor(1, 2)),
	)
	.encode();
	let (start, end) = match (&range.start, &range.end) {
		(Bound::Excluded(s), Bound::Excluded(e)) => (s.as_slice(), e.as_slice()),
		other => panic!("expected an excluded cursor start and an excluded prefix-only end, got {other:?}"),
	};

	let mut cursor = RangeCursor::default();
	let batch = s
		.range_next(
			&system_ctx(),
			t,
			&mut cursor,
			Bound::Excluded(start),
			Bound::Excluded(end),
			MultiVersionScope::AsOf {
				read: CommitVersion(10),
			},
			1024,
		)
		.unwrap();
	assert_eq!(batch.entries.len(), 2, "resuming past the first row must still reach the other two");
}
#[test]
fn partitioned_schema_expired_keys_scan_finds_rows() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	s.set(
		CommitVersion(1),
		HashMap::from([(
			partitioned_table(),
			vec![(partitioned_key(1, 1), Some(stamped(100))), (partitioned_key(1, 2), Some(stamped(200)))],
		)]),
	)
	.unwrap();

	assert_eq!(
		partitioned_expired_at(&s, partitioned_table(), 150),
		vec![1],
		"the narrow partitioned schema must still surface expiry candidates through its own columns"
	);
}

#[test]
fn partitioned_expired_keys_resume_breaks_a_shared_stamp_tie_in_encoded_key_order() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let low = 1u128;
	let high = (1u128 << 127) | 3;
	s.set(
		CommitVersion(1),
		HashMap::from([(
			partitioned_table(),
			vec![
				(partitioned_key(low, 1), Some(stamped(100))),
				(partitioned_key(low, 2), Some(stamped(100))),
				(partitioned_key(high, 1), Some(stamped(100))),
				(partitioned_key(low, 3), Some(stamped(200))),
			],
		)]),
	)
	.unwrap();

	let mut tied: Vec<(u128, u64)> = vec![(low, 1), (low, 2), (high, 1)];
	tied.sort_by(|a, b| partitioned_key(a.0, a.1).as_slice().cmp(partitioned_key(b.0, b.1).as_slice()));
	let mut expected = tied.clone();
	expected.push((low, 3));

	let mut seen = Vec::new();
	let mut cursor: Option<(DateTime, EncodedKey)> = None;
	loop {
		let batch = s
			.expired_keys(
				partitioned_table(),
				at(1_000),
				cursor.as_ref().map(|(a, k)| (*a, k.as_slice())),
				1,
			)
			.unwrap();
		let Some((k, a)) = batch.last().cloned() else {
			break;
		};
		let decoded = PartitionedRowKey::decode(&k).unwrap();
		seen.push((u128::from_be_bytes(decoded.partition.as_bytes().try_into().unwrap()), decoded.row.0));
		cursor = Some((a, k));
	}

	assert_eq!(
		seen, expected,
		"threading the cursor must walk every candidate once, oldest stamp first and ties broken \
		 exactly as the encoded keys sort"
	);
	assert_eq!(seen[0], (low, 2), "partition bytes sort ascending, so the smaller partition must lead the tie");
}

#[test]
fn partitioned_schema_paginated_full_scan_reaches_every_row_across_many_partitions() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = partitioned_table();
	let mut writes = Vec::new();
	let mut seed = 0x9E3779B97F4A7C15u64;
	for _ in 1u128..=64 {
		seed ^= seed << 13;
		seed ^= seed >> 7;
		seed ^= seed << 17;
		let hi = seed as u128;
		seed ^= seed << 13;
		seed ^= seed >> 7;
		seed ^= seed << 17;
		let lo = seed as u128;
		let p = (hi << 64) | lo;
		writes.push((partitioned_key(p, 1), Some(row(b"a"))));
		writes.push((partitioned_key(p, 2), Some(row(b"b"))));
	}
	s.set(CommitVersion(1), HashMap::from([(t, writes)])).unwrap();

	let range = PartitionedRowKey::full_scan(StorageId::Table(TableId::persistent(2))).encode();
	let (start, end) = match (&range.start, &range.end) {
		(Bound::Included(s), Bound::Excluded(e)) => (s.as_slice(), e.as_slice()),
		other => panic!("expected an included prefix start and an excluded prefix end, got {other:?}"),
	};

	let mut cursor = RangeCursor::default();
	let mut total = 0usize;
	loop {
		let batch = s
			.range_next(
				&system_ctx(),
				t,
				&mut cursor,
				Bound::Included(start),
				Bound::Excluded(end),
				MultiVersionScope::AsOf {
					read: CommitVersion(10),
				},
				4,
			)
			.unwrap();
		total += batch.entries.len();
		if cursor.is_exhausted() {
			break;
		}
	}
	assert_eq!(total, 128, "a paginated full-table scan with a small batch size must reach every row");
}

#[test]
fn partitioned_schema_paginated_scan_yields_exactly_the_encoded_key_order_in_both_directions() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let t = partitioned_table();
	let partitions: [u128; 4] = [1, (1u128 << 64) | 7, (1u128 << 127) | 3, (1u128 << 127) | (1u128 << 63) | 9];
	let mut written = Vec::new();
	let mut writes = Vec::new();
	for p in partitions {
		for r in 1u64..=3 {
			let k = partitioned_key(p, r);
			written.push((k.clone(), p, r));
			writes.push((k, Some(row(b"a"))));
		}
	}
	s.set(CommitVersion(1), HashMap::from([(t, writes)])).unwrap();

	let mut forward_expected = written.clone();
	forward_expected.sort_by(|a, b| a.0.as_slice().cmp(b.0.as_slice()));
	let forward_expected: Vec<(u128, u64)> = forward_expected.iter().map(|(_, p, r)| (*p, *r)).collect();
	let mut reverse_expected = forward_expected.clone();
	reverse_expected.reverse();

	let range = PartitionedRowKey::full_scan(StorageId::Table(TableId::persistent(2))).encode();
	let (start, end) = match (&range.start, &range.end) {
		(Bound::Included(s), Bound::Excluded(e)) => (s.as_slice(), e.as_slice()),
		other => panic!("expected an included prefix start and an excluded prefix end, got {other:?}"),
	};

	let forward = paginate_partitioned(&s, t, start, end, false);
	assert_eq!(
		forward, forward_expected,
		"a paginated forward scan must walk the encoded keys ascending, partition then row"
	);

	let reverse = paginate_partitioned(&s, t, start, end, true);
	assert_eq!(
		reverse, reverse_expected,
		"a paginated reverse scan must walk the same encoded keys descending, the exact mirror"
	);
}

fn paginate_partitioned(
	s: &SqlitePersistentStorage,
	t: EntryKind,
	start: &[u8],
	end: &[u8],
	reverse: bool,
) -> Vec<(u128, u64)> {
	let mut cursor = RangeCursor::default();
	let mut out = Vec::new();
	loop {
		let scope = MultiVersionScope::AsOf {
			read: CommitVersion(10),
		};
		let batch = if reverse {
			s.range_rev_next(
				&system_ctx(),
				t,
				&mut cursor,
				Bound::Included(start),
				Bound::Excluded(end),
				scope,
				2,
			)
		} else {
			s.range_next(
				&system_ctx(),
				t,
				&mut cursor,
				Bound::Included(start),
				Bound::Excluded(end),
				scope,
				2,
			)
		}
		.unwrap();
		for entry in &batch.entries {
			let decoded = PartitionedRowKey::decode(&entry.key).unwrap();
			out.push((
				u128::from_be_bytes(decoded.partition.as_bytes().try_into().unwrap()),
				decoded.row.0,
			));
		}
		if cursor.is_exhausted() {
			return out;
		}
	}
}

#[test]
fn expiry_discovery_uses_the_partial_index() {
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	for n in 1..=200u64 {
		s.set(CommitVersion(n), HashMap::from([(table(), vec![(key(n), Some(stamped(n)))])])).unwrap();
	}
	let guard = s.inner.conn.lock();
	let conn = guard.as_ref().expect("write connection is present");
	let table_name = s.table_sql(conn, table()).unwrap().table_name.clone();
	conn.execute_batch("ANALYZE").unwrap();
	let sql = format!("EXPLAIN QUERY PLAN {}", build_expired_keys_sql(&table_name, false, 100));
	let details: Vec<String> = conn
		.prepare(&sql)
		.unwrap()
		.query_map([0i64], |r| r.get::<_, String>(3))
		.unwrap()
		.map(|r| r.unwrap())
		.collect();

	assert!(
		details.iter().any(|d| d.contains(&format!("{table_name}__expiry"))),
		"expiry discovery must use the partial expiry index; query plan was {details:?}"
	);
}

fn reader_reprepares(s: &SqlitePersistentStorage) -> i32 {
	let guard = s.inner.readers.acquire();
	let conn = guard.as_ref().expect("read connection is present");
	let mut total = 0;
	// SAFETY: the guard keeps conn alive for the whole walk, and with it every statement it owns
	unsafe {
		let db = conn.handle();
		let mut stmt = sqlite3_next_stmt(db, null_mut());
		while !stmt.is_null() {
			total += sqlite3_stmt_status(stmt, SQLITE_STMTSTATUS_REPREPARE, 0);
			stmt = sqlite3_next_stmt(db, stmt);
		}
	}
	total
}

fn one_reader() -> (SqlitePersistentStorage, SqliteTempPathGuard) {
	let (mut config, guard) = SqliteConfig::in_memory();
	config.read_pool_size = 1;
	(SqlitePersistentStorage::new(config), guard)
}

fn drain(s: &SqlitePersistentStorage, t: EntryKind, range: &EncodedKeyRange, reverse: bool) -> usize {
	let start = range.start.as_ref().map(|k| k.as_slice());
	let end = range.end.as_ref().map(|k| k.as_slice());
	let mut cursor = RangeCursor::default();
	let mut served = 0;
	while !cursor.is_exhausted() {
		let scope = MultiVersionScope::AsOf {
			read: CommitVersion(10),
		};
		let batch = if reverse {
			s.range_rev_next(&system_ctx(), t, &mut cursor, start, end, scope, 2)
		} else {
			s.range_next(&system_ctx(), t, &mut cursor, start, end, scope, 2)
		};
		served += batch.unwrap().entries.len();
	}
	served
}

fn typed_pages<K: 'static>(
	t: EntryKind,
	mut chunk: impl FnMut(
		&mut Cursor<RangeStop, K>,
		NarrowRangeRequest<'static, K>,
	) -> Result<RangeBatch<K>, ValueError>,
) -> usize {
	let mut served = 0;
	for descending in [false, true] {
		let mut cursor = Cursor::default();
		for _ in 0..2 {
			let request = NarrowRangeRequest {
				table: t,
				start: Bound::Unbounded,
				end: Bound::Unbounded,
				scope: MultiVersionScope::AsOf {
					read: CommitVersion(10),
				},
				batch_size: 2,
				descending,
			};
			served += chunk(&mut cursor, request).unwrap().entries.len();
		}
	}
	served
}

fn key_pages(s: &SqlitePersistentStorage, t: EntryKind) -> usize {
	let first = s.current_key_slice(t, None, 2).unwrap();
	let second = s.current_key_slice(t, first.last(), 2).unwrap();
	first.len() + second.len()
}

#[test]
fn every_range_shape_runs_its_cached_statement_without_preparing_it_again() {
	let (s, _guard) = one_reader();
	let partitioned_rows = [1u128, 2].into_iter().flat_map(|p| (1u64..=3).map(move |n| (p, n)));
	s.set(
		CommitVersion(1),
		HashMap::from([
			(table(), (1u64..=6).map(|n| (key(n), Some(row(b"v")))).collect::<Vec<_>>()),
			(
				partitioned_table(),
				partitioned_rows
					.clone()
					.map(|(p, n)| (partitioned_key(p, n), Some(row(b"v"))))
					.collect(),
			),
			(series_table(), (1u64..=6).map(|n| (series_key(Some(1), n, 0), Some(row(b"v")))).collect()),
			(
				partitioned_series_table(),
				partitioned_rows
					.map(|(p, n)| (partitioned_series_key(p, n, 0), Some(row(b"v"))))
					.collect(),
			),
		]),
	)
	.unwrap();

	let partitioned_scan = PartitionedRowKey::full_scan(StorageId::Table(TableId::persistent(2))).encode();
	let one_partition = PartitionedRowKey::partition_range(
		StorageId::Table(TableId::persistent(2)),
		Partition::from_encoded(&1u128.to_be_bytes()),
	)
	.encode();
	let scans = [
		(table(), RowKey::full_scan(StorageId::Table(TableId::persistent(1))).encode(), 6),
		(partitioned_table(), partitioned_scan, 6),
		(partitioned_table(), one_partition, 3),
		(series_table(), SeriesRowKeyRange::full_scan(series_storage(), None).encode(), 6),
		(partitioned_series_table(), PartitionedSeriesRowKeyRange::full_scan(series_storage()).encode(), 6),
	];
	for (t, range, rows) in &scans {
		assert_eq!(drain(&s, *t, range, false), *rows, "{t:?} forward");
		assert_eq!(drain(&s, *t, range, true), *rows, "{t:?} reverse");
	}
	assert_eq!(typed_pages(table(), |c, r| s.range_chunk_row(&system_ctx(), c, r)), 8);
	assert_eq!(typed_pages(partitioned_table(), |c, r| s.range_chunk_partitioned(&system_ctx(), c, r)), 8);
	assert_eq!(typed_pages(series_table(), |c, r| s.range_chunk_series(&system_ctx(), c, r)), 8);
	assert_eq!(
		typed_pages(partitioned_series_table(), |c, r| s.range_chunk_partitioned_series(&system_ctx(), c, r)),
		8
	);
	for t in [table(), partitioned_table(), series_table(), partitioned_series_table()] {
		assert_eq!(key_pages(&s, t), 4, "{t:?} current keys");
	}
	assert_eq!(reader_reprepares(&s), 0, "every narrow range shape must reuse its prepared statement");

	let (blob, _blob_guard) = one_reader();
	let t = series_table();
	{
		let conn_guard = blob.inner.conn.lock();
		let conn = conn_guard.as_ref().expect("write connection is present");
		conn.execute_batch(&build_create_current_sql(&current_table_name(t))).unwrap();
	}
	blob.set(
		CommitVersion(1),
		HashMap::from([(t, (1u64..=6).map(|n| (series_key(Some(1), n, 0), Some(row(b"v")))).collect())]),
	)
	.unwrap();
	assert_eq!(resolved_schema(&blob, t), SqliteSchema::Blob);
	let range = SeriesRowKeyRange::full_scan(series_storage(), None).encode();
	assert_eq!(drain(&blob, t, &range, false), 6);
	assert_eq!(drain(&blob, t, &range, true), 6);
	assert_eq!(key_pages(&blob, t), 4);
	assert_eq!(reader_reprepares(&blob), 0, "every blob range shape must reuse its prepared statement");
}

fn take_reader_vm_steps(s: &SqlitePersistentStorage) -> i32 {
	let guard = s.inner.readers.acquire();
	let conn = guard.as_ref().expect("read connection is present");
	let mut total = 0;
	// SAFETY: the guard keeps conn alive for the whole walk, and with it every statement it owns
	unsafe {
		let db = conn.handle();
		let mut stmt = sqlite3_next_stmt(db, null_mut());
		while !stmt.is_null() {
			total += sqlite3_stmt_status(stmt, SQLITE_STMTSTATUS_VM_STEP, 1);
			stmt = sqlite3_next_stmt(db, stmt);
		}
	}
	total
}

fn chunk_steps(s: &SqlitePersistentStorage, t: EntryKind, keys: &[EncodedKey], reverse: bool) -> Vec<i32> {
	let mut sorted = keys.to_vec();
	sorted.sort();
	let start = Bound::Included(sorted[0].as_slice());
	let end = Bound::Included(sorted[sorted.len() - 1].as_slice());
	let mut cursor = RangeCursor::default();
	let mut served: Vec<EncodedKey> = Vec::new();
	let mut steps = Vec::new();
	take_reader_vm_steps(s);
	while !cursor.is_exhausted() {
		let scope = MultiVersionScope::AsOf {
			read: CommitVersion(10),
		};
		let batch = if reverse {
			s.range_rev_next(&system_ctx(), t, &mut cursor, start, end, scope, 8)
		} else {
			s.range_next(&system_ctx(), t, &mut cursor, start, end, scope, 8)
		};
		served.extend(batch.unwrap().entries.into_iter().map(|e| e.key));
		steps.push(take_reader_vm_steps(s));
	}
	served.sort();
	assert_eq!(served, sorted, "a chunked bounded range must serve every row exactly once");
	steps
}

fn reverse_read_cost(s: &SqlitePersistentStorage, t: EntryKind, range: &EncodedKeyRange) -> (usize, i32) {
	let start = range.start.as_ref().map(|k| k.as_slice());
	let end = range.end.as_ref().map(|k| k.as_slice());
	let mut cursor = RangeCursor::default();
	let mut served = 0;
	take_reader_vm_steps(s);
	while !cursor.is_exhausted() {
		let scope = MultiVersionScope::AsOf {
			read: CommitVersion(10),
		};
		served += s.range_rev_next(&system_ctx(), t, &mut cursor, start, end, scope, 32).unwrap().entries.len();
	}
	(served, take_reader_vm_steps(s))
}

#[test]
fn a_reverse_resume_read_of_one_partition_does_not_walk_the_other_partitions() {
	let (s, _guard) = one_reader();
	let t = partitioned_table();
	let storage = StorageId::Table(TableId::persistent(2));
	let keys: Vec<EncodedKey> = (1u64..=2000).map(|n| partitioned_key(n as u128, n)).collect();
	s.set(CommitVersion(1), HashMap::from([(t, keys.iter().map(|k| (k.clone(), Some(row(b"v")))).collect())]))
		.unwrap();

	let plain =
		PartitionedRowKey::partition_range(storage, Partition::from_encoded(&u128::to_be_bytes(1000))).encode();
	let resume = TaggedKey::from(PartitionedRowKey::new(
		storage,
		Partition::from_encoded(&u128::to_be_bytes(1000)),
		RowNumber(999),
	));
	let resumed = PartitionedRowKey::partition_range(storage, Partition::from_encoded(&u128::to_be_bytes(1000)))
		.resume_before(Some(&resume))
		.encode();

	let (plain_rows, plain_steps) = reverse_read_cost(&s, t, &plain);
	let (resumed_rows, resumed_steps) = reverse_read_cost(&s, t, &resumed);
	assert_eq!(plain_rows, 1);
	assert_eq!(resumed_rows, 1, "the resumed read served rows of other partitions");
	assert!(
		resumed_steps <= plain_steps * 4,
		"the resumed read took {resumed_steps} vm steps against {plain_steps} for the whole partition, so it \
		 walks rows outside its partition"
	);
}

#[test]
fn a_deep_chunk_of_a_bounded_range_costs_what_the_first_chunk_costs() {
	let (s, _guard) = one_reader();
	let shapes: [(EntryKind, Vec<EncodedKey>); 3] = [
		(table(), (1u64..=2000).map(key).collect()),
		(series_table(), (0u64..2000).map(|n| series_key(None, n, 0)).collect()),
		(partitioned_series_table(), (0u64..2000).map(|n| partitioned_series_key(7, n, 0)).collect()),
	];
	for (t, keys) in &shapes {
		s.set(
			CommitVersion(1),
			HashMap::from([(*t, keys.iter().map(|k| (k.clone(), Some(row(b"v")))).collect())]),
		)
		.unwrap();
		for reverse in [false, true] {
			let steps = chunk_steps(&s, *t, keys, reverse);
			let first = steps[0];
			let deepest = steps[steps.len() - 2];
			assert!(
				deepest <= first * 4,
				"{t:?} reverse={reverse}: the last full chunk took {deepest} vm steps against {first} for \
				 the first, so each resumed chunk rescans the rows before it"
			);
		}
	}
}

fn multi_rows(s: &SqlitePersistentStorage) -> (usize, Option<RangeStop>) {
	let mut cursor = RangeCursor::default();
	let scope = MultiVersionScope::AsOf {
		read: CommitVersion(10),
	};
	let batch = s
		.range_next(
			&system_ctx(),
			EntryKind::Multi,
			&mut cursor,
			Bound::Unbounded,
			Bound::Unbounded,
			scope,
			100,
		)
		.unwrap();
	(batch.entries.len(), cursor.stop().copied())
}

fn write_multi_row(s: &SqlitePersistentStorage) {
	let entry = (EncodedKey::new(vec![1u8]), Some(row(b"v")));
	s.set(CommitVersion(1), HashMap::from([(EntryKind::Multi, vec![entry])])).unwrap();
}

#[test]
fn a_table_created_after_an_empty_read_is_read_at_once_on_every_thread() {
	// An empty answer that outlives the creation would hide every committed row from later scans.
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	thread::scope(|scope| {
		scope.spawn(|| assert_eq!(multi_rows(&s), (0, Some(RangeStop::AbsentTable))));
	});
	assert_eq!(multi_rows(&s), (0, Some(RangeStop::AbsentTable)));

	write_multi_row(&s);

	thread::scope(|scope| {
		scope.spawn(|| assert_eq!(multi_rows(&s), (1, Some(RangeStop::Scanned))));
	});
	assert_eq!(multi_rows(&s), (1, Some(RangeStop::Scanned)));
}

#[test]
fn a_table_is_read_once_its_creation_commits_and_not_when_it_rolls_back() {
	// A rolled back creation must leave the table missing, and must not hide the one that commits later.
	let (s, _guard) = SqlitePersistentStorage::in_memory();
	let create = build_create_current_sql(&current_table_name(EntryKind::Multi));
	{
		let guard = s.inner.conn.lock();
		let conn = guard.as_ref().expect("write connection is present");
		conn.execute_batch("BEGIN IMMEDIATE").unwrap();
		conn.execute_batch(&create).unwrap();
		assert_eq!(multi_rows(&s), (0, Some(RangeStop::AbsentTable)), "an uncommitted table is not there yet");
		conn.execute_batch("ROLLBACK").unwrap();
		assert_eq!(multi_rows(&s), (0, Some(RangeStop::AbsentTable)), "a rolled back table is not there");
		conn.execute_batch(&create).unwrap();
	}
	assert_eq!(multi_rows(&s), (0, Some(RangeStop::Scanned)), "a committed table is there, even when empty");
}

#[test]
fn a_table_another_handle_creates_is_read_at_once() {
	// The file is the only thing two handles share, so an answer kept in memory alone would miss this table.
	let (config, _guard) = SqliteConfig::in_memory();
	let reader = SqlitePersistentStorage::new(config.clone());
	let writer = SqlitePersistentStorage::new(config);
	assert_eq!(multi_rows(&reader), (0, Some(RangeStop::AbsentTable)));

	write_multi_row(&writer);

	assert_eq!(multi_rows(&reader), (1, Some(RangeStop::Scanned)));
}

#[test]
fn a_reopened_file_with_tables_is_read() {
	// A new handle has seen no table yet, so it must ask the file and never assume a fresh one.
	let (config, _guard) = SqliteConfig::in_memory();
	let first = SqlitePersistentStorage::new(config.clone());
	write_multi_row(&first);
	first.shutdown().unwrap();

	assert_eq!(multi_rows(&SqlitePersistentStorage::new(config)), (1, Some(RangeStop::Scanned)));
}

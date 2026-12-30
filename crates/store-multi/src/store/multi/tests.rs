// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::{Cell, RefCell},
	ops::{Bound, RangeInclusive},
	rc::Rc,
	slice::from_ref,
	sync::Arc,
};

use reifydb_codec::{key::encoded::EncodedKeyRange, row::bytes::EncodedBytes};
use reifydb_core::interface::store::{
	EntryKind, EntryLayout, MultiVersionCommit, MultiVersionGet, WalCheckpoint, classify_key, storage_key,
};
use reifydb_filter::actor::FilterMessage;
use reifydb_model::{
	common::CommitVersion,
	delta::{Delta, SetPre},
	interface::catalog::{flow::OperatorId, id::object::TableId, storage::StorageId},
	key::{
		any::TaggedKey,
		operator::state::{KeyspaceId, OperatorStateKey, group::GroupId},
		row::{RowKey, RowKeyRange, StorageRowKey},
	},
	lifecycle::floor::FlushFloor,
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_store_commit::{MultiVersionScope, RangeCursor, RangeStop, RawEntry, VersionedGetResult};
use reifydb_value::{
	byte_size::ByteSize, cow_vec, error::ValueError, util::cowvec::CowVec, value::row_number::RowNumber,
};

use super::{MultiVersionRangeCursor, RowRangeCursor, TIER_SCAN_CHUNK_SIZE, keys::Keys, scan_tiers_latest};

const STORAGE: StorageId = StorageId::Table(TableId::persistent(1));
const DURABLE: StorageId = StorageId::Table(TableId::persistent(77));
const VOLATILE: StorageId = StorageId::Table(TableId::volatile(77));
const GHOST: u64 = 7;
const HEAVY: u64 = 192;
const LIGHT: u64 = 20;
const ROWS: u64 = 200;
const PERSISTED: u64 = 200;
const BUFFERED: u64 = 200;
const WHOLE_SCAN: u64 = 1_000;
const FLUSHED: u64 = 21;
const RESUMED: u64 = 30;
const FILL: u64 = 1_000_000;
const FILLERS: RangeInclusive<u64> = 1_000_000..=1_000_639;

const TARGETS_CLAIM: RangeInclusive<u64> = 100..=107;
const TARGETS_IDLE: RangeInclusive<u64> = 2_000_000..=2_000_031;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

struct NoWalCheckpoint;

impl WalCheckpoint for NoWalCheckpoint {
	fn make_durable(&self) -> Result<CommitVersion, ValueError> {
		Ok(CommitVersion(i64::MAX as u64))
	}

	fn saved_through(&self, _version: CommitVersion) -> Result<(), ValueError> {
		Ok(())
	}
}
use crate::{
	store::StandardMultiStore,
	tier::{
		TierStorage,
		point::MultiPointConfig,
		range::{MultiRangeConfig, PartitionId},
	},
};

#[test]
fn typed_row_scan_terminates_without_a_persistent_tier() {
	let store = StandardMultiStore::testing_memory();
	for n in 1..=5u64 {
		commit_row(&store, n, n);
	}

	let mut cursor = RowRangeCursor::default();
	let batch = store
		.range_next_row(
			&system_ctx(),
			&mut cursor,
			STORAGE,
			Bound::Unbounded,
			Bound::Unbounded,
			MultiVersionScope::AsOf {
				read: CommitVersion(100),
			},
			16,
		)
		.unwrap();

	assert_eq!(batch.items.len(), 5, "an in-memory store must serve its rows from the commit tier alone");
	assert!(!batch.has_more, "the scan must report itself over rather than spin on an unconfigured tier");
}

#[test]
fn typed_row_scan_returns_exactly_what_the_encoded_scan_returns() {
	let (store, _g) = StandardMultiStore::testing_memory_with_persistent_sqlite();
	store.set_wal_checkpoint(Arc::new(NoWalCheckpoint));
	for n in 1..=40u64 {
		commit_row(&store, n, n);
	}
	flush(&store, CommitVersion(20));
	for n in 41..=60u64 {
		commit_row(&store, n, n);
	}

	let scope = MultiVersionScope::AsOf {
		read: CommitVersion(1000),
	};

	let mut encoded_cursor = MultiVersionRangeCursor::new();
	let mut encoded: Vec<(u64, Vec<u8>, u64)> = Vec::new();
	loop {
		let batch = store
			.range_next(
				&system_ctx(),
				&mut encoded_cursor,
				RowKeyRange::scan_range(STORAGE, None).encode(),
				scope,
				16,
			)
			.unwrap();
		for item in &batch.items {
			let TaggedKey::Row(key) = &item.key else {
				panic!("the scan must yield row keys")
			};
			encoded.push((key.row.0, item.bytes.0.to_vec(), item.version.0));
		}
		if !batch.has_more {
			break;
		}
	}

	let mut typed_cursor = RowRangeCursor::default();
	let mut typed: Vec<(u64, Vec<u8>, u64)> = Vec::new();
	loop {
		let batch = store
			.range_next_row(
				&system_ctx(),
				&mut typed_cursor,
				STORAGE,
				Bound::Unbounded,
				Bound::Unbounded,
				scope,
				16,
			)
			.unwrap();
		for item in &batch.items {
			typed.push((item.key.row().0, item.bytes.0.to_vec(), item.version.0));
		}
		if !batch.has_more {
			break;
		}
	}

	assert_eq!(encoded.len(), 60, "the encoded scan must see every committed row or it is not a baseline");
	assert_eq!(typed, encoded, "the typed scan must be indistinguishable from the encoded one");

	let resume = StorageRowKey::new(RowNumber(50));
	let mut resumed_cursor = RowRangeCursor::default();
	let mut resumed: Vec<u64> = Vec::new();
	loop {
		let batch = store
			.range_next_row(
				&system_ctx(),
				&mut resumed_cursor,
				STORAGE,
				Bound::Excluded(resume),
				Bound::Unbounded,
				scope,
				16,
			)
			.unwrap();
		for item in &batch.items {
			resumed.push(item.key.row().0);
		}
		if !batch.has_more {
			break;
		}
	}

	let expected: Vec<u64> = (1..=49).rev().collect();
	assert_eq!(resumed, expected, "an excluded start must drop the key itself and every row before it");
}

fn commit_row(store: &StandardMultiStore, n: u64, version: u64) {
	MultiVersionCommit::commit(
		store,
		cow_vec![Delta::Set {
			key: TaggedKey::from(RowKey::new(STORAGE, n)),
			bytes: EncodedBytes(CowVec::new(format!("v{n}").into_bytes())),
			pre: SetPre::Unknown,
		}],
		CommitVersion(version),
	)
	.unwrap();
}

struct FixedFlushFloor(CommitVersion);

impl FlushFloor for FixedFlushFloor {
	fn floor(&self) -> CommitVersion {
		self.0
	}
}

fn flush(store: &StandardMultiStore, cutoff: CommitVersion) {
	store.set_flush_floor(Arc::new(FixedFlushFloor(cutoff)));
	store.flush_pending_blocking();
}

#[test]
fn a_full_scan_claims_every_bucket_it_walks_to_the_edge() {
	let (store, _g) = StandardMultiStore::testing_memory_with_persistent_sqlite();
	store.set_wal_checkpoint(Arc::new(NoWalCheckpoint));

	for n in 1..=HEAVY {
		commit_row(&store, n, 1);
	}
	for n in 0..LIGHT {
		commit_row(&store, (1u64 << 16) + n, 1);
	}
	flush(&store, CommitVersion(1));

	let range = store.range.clone().expect("range tier configured");
	let kind = EntryKind::Source(STORAGE, EntryLayout::Row);
	let heavy = PartitionId::of(kind, &StorageRowKey::new(RowNumber(1)));
	let light = PartitionId::of(kind, &StorageRowKey::new(RowNumber(1u64 << 16)));
	assert_ne!(heavy, light, "the two row groups must land in different buckets");
	assert_eq!(range.complete_partitions().iter().sum::<usize>(), 0, "nothing is claimed before the scan");

	let scanned = store
		.range(
			&system_ctx(),
			RowKey::full_scan(STORAGE).encode(),
			MultiVersionScope::AsOf {
				read: CommitVersion(10),
			},
			32,
		)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(scanned.len() as u64, HEAVY + LIGHT, "the scan returns every row");

	assert_eq!(
		range.complete_partitions().iter().sum::<usize>(),
		2,
		"both buckets the scan walked to their edge must be claimed"
	);
}

#[test]
fn operator_state_commit_does_not_populate_the_point_tier() {
	let (store, _g) = StandardMultiStore::testing_memory_with_persistent_sqlite();
	let point = store.point.clone().expect("point tier configured");

	let opkey = OperatorStateKey::new(OperatorId(7), GroupId::ROOT, KeyspaceId::CUSTOM_UNMANAGED, vec![1, 2, 3]);
	let encoded = opkey.encode();
	MultiVersionCommit::commit(
		&store,
		cow_vec![Delta::Set {
			key: TaggedKey::from(opkey.clone()),
			bytes: EncodedBytes(CowVec::new(b"state-v10".to_vec())),
			pre: SetPre::Unknown,
		}],
		CommitVersion(10),
	)
	.unwrap();

	assert!(
		matches!(
			point.get(classify_key(&encoded), storage_key(&encoded).1, &encoded, CommitVersion(10)),
			VersionedGetResult::NotFound
		),
		"an operator commit must not write through into the point tier"
	);
	assert_eq!(
		store.point_shard_metrics().iter().map(|shard| shard.entries).sum::<usize>(),
		0,
		"no operator row may become resident on commit"
	);

	let row = MultiVersionGet::get(
		&store,
		&system_ctx(),
		from_ref(&TaggedKey::from(opkey.clone())),
		CommitVersion(10),
	)
	.unwrap()
	.remove(0)
	.expect("the committed operator state must still be readable through the store");
	assert_eq!(row.bytes.as_slice(), b"state-v10");
	assert_eq!(row.version, CommitVersion(10));

	assert!(
		matches!(
			point.get(classify_key(&encoded), storage_key(&encoded).1, &encoded, CommitVersion(10)),
			VersionedGetResult::NotFound
		),
		"a store-level operator read must not back-populate the point tier"
	);
}

#[test]
fn a_source_row_written_into_a_covered_partition_is_read_beside_the_cached_rows() {
	let (store, _g) = StandardMultiStore::testing_memory_with_persistent_sqlite();
	let range = store.range.clone().expect("range tier configured");

	let neighbor = RowKey::encoded(STORAGE, 1);
	let kind = classify_key(&neighbor);
	let partition = PartitionId::of(kind, &StorageRowKey::new(RowNumber(1)));
	assert_eq!(
		PartitionId::of(kind, &StorageRowKey::new(RowNumber(2))),
		partition,
		"both source rows must share a partition for this test to exercise the retraction"
	);
	assert!(
		range.materialize_scanned_chunk(
			kind,
			&RowKey::storage_start(STORAGE),
			&RowKey::storage_end(STORAGE),
			&[RawEntry {
				key: neighbor,
				version: CommitVersion(1),
				value: Some(CowVec::new(b"neighbor".to_vec())),
			}],
			range.head_token(),
			range.retractions(),
		),
		"the seeding chunk must publish its claim"
	);
	assert_eq!(
		range.complete_partitions().iter().sum::<usize>(),
		1,
		"the partition must start range-complete, or no scan below is served from it"
	);

	commit_row(&store, 2, 5);

	assert_eq!(range.complete_partitions().iter().sum::<usize>(), 1, "a commit must leave the claim standing");
	assert_eq!(
		drain_forward(&store, &mut MultiVersionRangeCursor::new(), 5),
		[1, 2],
		"row 1 lives only in the cache and row 2 only in the buffer, so losing either source loses a row"
	);

	store.set_wal_checkpoint(Arc::new(NoWalCheckpoint));
	flush(&store, CommitVersion(5));
	assert_eq!(
		drain_forward(&store, &mut MultiVersionRangeCursor::new(), 5),
		[1, 2],
		"the flush must place row 2 in the claimed partition before the buffer lets go of it"
	);
}

fn drain_forward(store: &StandardMultiStore, cursor: &mut MultiVersionRangeCursor, read: u64) -> Vec<u64> {
	let mut seen = Vec::new();
	loop {
		let batch = store
			.range_next(
				&system_ctx(),
				cursor,
				RowKey::full_scan(STORAGE).encode(),
				MultiVersionScope::AsOf {
					read: CommitVersion(read),
				},
				2,
			)
			.unwrap();
		seen.extend(batch.items.iter().map(|row| row.key.clone()));
		if !batch.has_more {
			return rows_of(seen);
		}
	}
}

fn drain_reverse(store: &StandardMultiStore, cursor: &mut MultiVersionRangeCursor, read: u64) -> Vec<u64> {
	let mut seen = Vec::new();
	loop {
		let batch = store
			.range_rev_next(
				&system_ctx(),
				cursor,
				RowKey::full_scan(STORAGE).encode(),
				MultiVersionScope::AsOf {
					read: CommitVersion(read),
				},
				2,
			)
			.unwrap();
		seen.extend(batch.items.iter().map(|row| row.key.clone()));
		if !batch.has_more {
			return rows_of(seen);
		}
	}
}

fn rows_of(keys: Vec<TaggedKey>) -> Vec<u64> {
	let mut rows: Vec<u64> = keys
		.iter()
		.map(|key| match key {
			TaggedKey::Row(row) => row.row.0,
			other => panic!("a row key, got {other:?}"),
		})
		.collect();
	rows.sort_unstable();
	rows.dedup();
	rows
}

fn store_without_read_tier() -> (StandardMultiStore, SqliteTempPathGuard) {
	let (store, guard) = StandardMultiStore::testing_memory_with_persistent_sqlite_tiers(
		MultiPointConfig {
			total_bytes: None,
			..MultiPointConfig::testing()
		},
		MultiRangeConfig {
			total_bytes: None,
			..MultiRangeConfig::testing()
		},
	);
	store.set_wal_checkpoint(Arc::new(NoWalCheckpoint));
	(store, guard)
}

fn persistent_table_stop(store: &StandardMultiStore) -> Option<RangeStop> {
	let persistent = store.persistent.as_ref().expect("the store must have a persistent tier");
	let mut probe = RangeCursor::new();
	persistent
		.range_next(
			&system_ctx(),
			EntryKind::Source(STORAGE, EntryLayout::Row),
			&mut probe,
			Bound::Unbounded,
			Bound::Unbounded,
			MultiVersionScope::AsOf {
				read: CommitVersion(1),
			},
			TIER_SCAN_CHUNK_SIZE,
		)
		.unwrap();
	probe.stop().copied()
}

fn seed_both_tiers(store: &StandardMultiStore, persist_the_low_rows: bool) {
	let (persist, buffer) = if persist_the_low_rows {
		(1..=PERSISTED, PERSISTED + 1..=PERSISTED + BUFFERED)
	} else {
		(PERSISTED + 1..=PERSISTED + BUFFERED, 1..=BUFFERED)
	};
	for n in persist {
		commit_row(store, n, 1);
	}
	flush(store, CommitVersion(1));
	for n in buffer {
		commit_row(store, n, 2);
	}
}

#[test]
fn a_scan_reading_both_tiers_loses_nothing_when_a_flush_lands_under_it() {
	let (store, _g) = store_without_read_tier();
	seed_both_tiers(&store, true);

	let mut cursor = MultiVersionRangeCursor::new();
	let first = store
		.range_next(
			&system_ctx(),
			&mut cursor,
			RowKey::full_scan(STORAGE).encode(),
			MultiVersionScope::AsOf {
				read: CommitVersion(2),
			},
			2,
		)
		.unwrap();
	assert!(first.has_more, "four hundred rows cannot fit in one tier chunk, so the scan must continue");
	assert_ne!(
		cursor.persistent.stop(),
		Some(&RangeStop::AbsentTable),
		"the persistent tier must hold a table here, or this is the empty-database case again"
	);
	assert!(
		cursor.persistent.last_key().is_some(),
		"the persistent tier contributed nothing, so the scan is not merging two live tiers"
	);

	flush(&store, CommitVersion(2));

	let mut seen = rows_of(first.items.iter().map(|row| row.key.clone()).collect());
	seen.extend(drain_forward(&store, &mut cursor, 2));
	seen.sort_unstable();
	seen.dedup();

	assert_eq!(
		seen,
		(1..=PERSISTED + BUFFERED).collect::<Vec<_>>(),
		"the merge dropped rows the flush moved from the buffer into a tier the scan had already read past"
	);
}

#[test]
fn a_reverse_scan_reading_both_tiers_loses_nothing_when_a_flush_lands_under_it() {
	let (store, _g) = store_without_read_tier();
	seed_both_tiers(&store, false);

	let mut cursor = MultiVersionRangeCursor::new();
	let first = store
		.range_rev_next(
			&system_ctx(),
			&mut cursor,
			RowKey::full_scan(STORAGE).encode(),
			MultiVersionScope::AsOf {
				read: CommitVersion(2),
			},
			2,
		)
		.unwrap();
	assert!(first.has_more, "four hundred rows cannot fit in one tier chunk, so the scan must continue");
	assert_ne!(
		cursor.persistent.stop(),
		Some(&RangeStop::AbsentTable),
		"the persistent tier must hold a table here, or this is the empty-database case again"
	);
	assert!(
		cursor.persistent.last_key().is_some(),
		"the persistent tier contributed nothing, so the scan is not merging two live tiers"
	);

	flush(&store, CommitVersion(2));

	let mut seen = rows_of(first.items.iter().map(|row| row.key.clone()).collect());
	seen.extend(drain_reverse(&store, &mut cursor, 2));
	seen.sort_unstable();
	seen.dedup();

	assert_eq!(
		seen,
		(1..=PERSISTED + BUFFERED).collect::<Vec<_>>(),
		"the reverse merge dropped rows the flush moved from the buffer into a tier the scan had already read past"
	);
}

#[test]
fn a_scan_over_many_batches_returns_each_row_once_after_the_absent_table_recheck() {
	let (store, _g) = store_without_read_tier();
	for n in 1..=ROWS {
		commit_row(&store, n, 1);
	}
	let scope = MultiVersionScope::AsOf {
		read: CommitVersion(1),
	};

	let mut cursor = MultiVersionRangeCursor::new();
	let first =
		store.range_next(&system_ctx(), &mut cursor, RowKey::full_scan(STORAGE).encode(), scope, 2).unwrap();
	let mut keys: Vec<_> = first.items.iter().map(|row| row.key.clone()).collect();

	flush(&store, CommitVersion(1));

	let mut has_more = first.has_more;
	while has_more {
		let batch = store
			.range_next(&system_ctx(), &mut cursor, RowKey::full_scan(STORAGE).encode(), scope, 2)
			.unwrap();
		keys.extend(batch.items.iter().map(|row| row.key.clone()));
		has_more = batch.has_more;
	}

	let total = keys.len();
	keys.sort();
	keys.dedup();
	assert_eq!(total, keys.len(), "the scan returned {} rows more than once", total - keys.len());
}

#[test]
fn a_full_reverse_batch_is_not_repeated_after_the_absent_table_recheck() {
	let (store, _g) = store_without_read_tier();
	for n in 1..=4 {
		commit_row(&store, n, 1);
	}
	let scope = MultiVersionScope::AsOf {
		read: CommitVersion(1),
	};

	let mut cursor = MultiVersionRangeCursor::new();
	let first = store
		.range_rev_next(&system_ctx(), &mut cursor, RowKey::full_scan(STORAGE).encode(), scope, 4)
		.unwrap();
	assert_eq!(first.items.len(), 4, "the batch must hold every row of the commit tier");

	flush(&store, CommitVersion(1));

	let second = store
		.range_rev_next(&system_ctx(), &mut cursor, RowKey::full_scan(STORAGE).encode(), scope, 4)
		.unwrap();
	assert!(second.items.is_empty(), "the scan returned {} rows a second time", second.items.len());
}

#[test]
fn a_full_batch_is_not_repeated_after_the_absent_table_recheck() {
	let (store, _g) = store_without_read_tier();
	for n in 1..=4 {
		commit_row(&store, n, 1);
	}
	let scope = MultiVersionScope::AsOf {
		read: CommitVersion(1),
	};

	let mut cursor = MultiVersionRangeCursor::new();
	let first =
		store.range_next(&system_ctx(), &mut cursor, RowKey::full_scan(STORAGE).encode(), scope, 4).unwrap();
	assert_eq!(first.items.len(), 4, "the batch must hold every row of the commit tier");

	flush(&store, CommitVersion(1));

	let second =
		store.range_next(&system_ctx(), &mut cursor, RowKey::full_scan(STORAGE).encode(), scope, 4).unwrap();
	assert!(second.items.is_empty(), "the scan returned {} rows a second time", second.items.len());
}

#[test]
fn a_scan_that_asked_persistent_before_its_table_existed_reads_it_again_once_the_buffer_drains() {
	let (store, _g) = store_without_read_tier();
	for n in 1..=ROWS {
		commit_row(&store, n, 1);
	}

	let mut cursor = MultiVersionRangeCursor::new();
	let first = store
		.range_next(
			&system_ctx(),
			&mut cursor,
			RowKey::full_scan(STORAGE).encode(),
			MultiVersionScope::AsOf {
				read: CommitVersion(1),
			},
			2,
		)
		.unwrap();
	assert!(first.has_more, "two hundred rows cannot fit in one tier chunk, so the scan must continue");
	assert_eq!(
		persistent_table_stop(&store),
		Some(RangeStop::AbsentTable),
		"nothing is flushed yet, so this test is not exercising the interleaving it exists for"
	);

	flush(&store, CommitVersion(1));

	let mut seen = rows_of(first.items.iter().map(|row| row.key.clone()).collect());
	seen.extend(drain_forward(&store, &mut cursor, 1));
	seen.sort_unstable();
	seen.dedup();

	assert_eq!(seen, (1..=ROWS).collect::<Vec<_>>(), "the scan dropped rows the flush moved out from under it");
}

#[test]
fn a_reverse_scan_that_asked_persistent_before_its_table_existed_reads_it_again_too() {
	let (store, _g) = store_without_read_tier();
	for n in 1..=ROWS {
		commit_row(&store, n, 1);
	}

	let mut cursor = MultiVersionRangeCursor::new();
	let first = store
		.range_rev_next(
			&system_ctx(),
			&mut cursor,
			RowKey::full_scan(STORAGE).encode(),
			MultiVersionScope::AsOf {
				read: CommitVersion(1),
			},
			2,
		)
		.unwrap();
	assert!(first.has_more, "two hundred rows cannot fit in one tier chunk, so the scan must continue");
	assert_eq!(
		persistent_table_stop(&store),
		Some(RangeStop::AbsentTable),
		"nothing is flushed yet, so this test is not exercising the interleaving it exists for"
	);

	flush(&store, CommitVersion(1));

	let mut seen = rows_of(first.items.iter().map(|row| row.key.clone()).collect());
	seen.extend(drain_reverse(&store, &mut cursor, 1));
	seen.sort_unstable();
	seen.dedup();

	assert_eq!(
		seen,
		(1..=ROWS).collect::<Vec<_>>(),
		"the reverse scan dropped rows the flush moved out from under it"
	);
}

fn seed_split(store: &StandardMultiStore, persisted: RangeInclusive<u64>, buffered: RangeInclusive<u64>) {
	for n in persisted {
		commit_row(store, n, 1);
	}
	flush(store, CommitVersion(1));
	for n in buffered {
		commit_row(store, n, 2);
	}
}

fn flush_between_passes_loses_nothing(
	persisted: RangeInclusive<u64>,
	buffered: RangeInclusive<u64>,
	persistent_finishes_in_one_read: bool,
	scan: fn(&StandardMultiStore) -> Vec<u64>,
) {
	assert!(
		buffered.clone().count() > TIER_SCAN_CHUNK_SIZE,
		"the buffer must outlast its first chunk, or the scan ends before a second pass reads it"
	);
	assert_eq!(
		persisted.clone().count() < TIER_SCAN_CHUNK_SIZE,
		persistent_finishes_in_one_read,
		"the persisted rows decide whether the first read finishes, so they must match the case under test"
	);
	let (store, _g) = store_without_read_tier();
	seed_split(&store, persisted.clone(), buffered.clone());

	let fired = Rc::new(Cell::new(false));
	{
		let store = store.clone();
		let fired = fired.clone();
		arm_pass_interlock(move || {
			flush(&store, CommitVersion(2));
			fired.set(true);
		});
	}

	let seen = scan(&store);

	assert!(fired.get(), "the flush never ran between two passes, so nothing moved under the scan");
	let mut expected: Vec<u64> = persisted.chain(buffered).collect();
	expected.sort_unstable();
	assert_eq!(
		seen, expected,
		"the merge dropped rows a flush moved into persistent between two passes of one batch"
	);
}

fn scan_forward_in_one_batch(store: &StandardMultiStore) -> Vec<u64> {
	let batch = store
		.range_next(
			&system_ctx(),
			&mut MultiVersionRangeCursor::new(),
			RowKey::full_scan(STORAGE).encode(),
			MultiVersionScope::AsOf {
				read: CommitVersion(2),
			},
			WHOLE_SCAN,
		)
		.unwrap();
	assert!(!batch.has_more, "the scan must end inside one batch, or the flush lands between batches instead");
	rows_of(batch.items.into_iter().map(|row| row.key).collect())
}

fn scan_reverse_in_one_batch(store: &StandardMultiStore) -> Vec<u64> {
	let batch = store
		.range_rev_next(
			&system_ctx(),
			&mut MultiVersionRangeCursor::new(),
			RowKey::full_scan(STORAGE).encode(),
			MultiVersionScope::AsOf {
				read: CommitVersion(2),
			},
			WHOLE_SCAN,
		)
		.unwrap();
	assert!(!batch.has_more, "the scan must end inside one batch, or the flush lands between batches instead");
	rows_of(batch.items.into_iter().map(|row| row.key).collect())
}

fn scan_rows_in_one_batch(store: &StandardMultiStore) -> Vec<u64> {
	let batch = store
		.range_next_row(
			&system_ctx(),
			&mut RowRangeCursor::default(),
			STORAGE,
			Bound::Unbounded,
			Bound::Unbounded,
			MultiVersionScope::AsOf {
				read: CommitVersion(2),
			},
			WHOLE_SCAN,
		)
		.unwrap();
	assert!(!batch.has_more, "the scan must end inside one batch, or the flush lands between batches instead");
	let mut rows: Vec<u64> = batch.items.iter().map(|item| item.key.row().0).collect();
	rows.sort_unstable();
	rows
}

#[test]
fn a_scan_whose_persistent_read_ran_past_the_buffer_loses_nothing_to_a_flush_between_passes() {
	flush_between_passes_loses_nothing(1..=40, 41..=120, false, scan_forward_in_one_batch);
}

#[test]
fn a_reverse_scan_whose_persistent_read_ran_past_the_buffer_loses_nothing_to_a_flush_between_passes() {
	flush_between_passes_loses_nothing(81..=120, 1..=80, false, scan_reverse_in_one_batch);
}

#[test]
fn a_row_scan_whose_persistent_read_ran_past_the_buffer_loses_nothing_to_a_flush_between_passes() {
	flush_between_passes_loses_nothing(1..=40, 41..=120, false, scan_rows_in_one_batch);
}

#[test]
fn a_scan_whose_persistent_read_finished_short_of_the_buffer_rereads_it_after_a_flush_between_passes() {
	flush_between_passes_loses_nothing(81..=100, 1..=80, true, scan_forward_in_one_batch);
}

#[test]
fn a_reverse_scan_whose_persistent_read_finished_short_of_the_buffer_rereads_it_after_a_flush_between_passes() {
	flush_between_passes_loses_nothing(1..=20, 21..=100, true, scan_reverse_in_one_batch);
}

#[test]
fn a_row_scan_whose_persistent_read_finished_short_of_the_buffer_rereads_it_after_a_flush_between_passes() {
	flush_between_passes_loses_nothing(81..=100, 1..=80, true, scan_rows_in_one_batch);
}

#[test]
fn a_materialize_whose_read_predates_a_flush_and_eviction_never_claims_the_flushed_row_away() {
	let (store, _g) = StandardMultiStore::testing_memory_with_persistent_sqlite();
	store.set_wal_checkpoint(Arc::new(NoWalCheckpoint));
	for n in (1..=40).filter(|n| *n != FLUSHED) {
		commit_row(&store, n, 1);
	}
	flush(&store, CommitVersion(1));
	commit_row(&store, FLUSHED, 2);

	let range = store.range.clone().expect("range tier configured");
	let kind = EntryKind::Source(STORAGE, EntryLayout::Row);
	let fired = Rc::new(Cell::new(false));
	{
		let store = store.clone();
		let fired = fired.clone();
		arm_read_interlock(move || {
			assert_eq!(
				range.complete_partitions().iter().sum::<usize>(),
				0,
				"the read must land before its own claim, or clearing ram wipes the claim and the rescan proves nothing"
			);
			store.flush_all_blocking();
			assert!(
				matches!(
					store.commit().get(
						kind,
						RowKey::encoded(STORAGE, FLUSHED).as_slice(),
						CommitVersion(u64::MAX)
					),
					VersionedGetResult::NotFound
				),
				"the flush must move the row out of the buffer, or the rescan reads it from there"
			);
			fired.set(true);
		});
	}

	let first = drain_forward(&store, &mut MultiVersionRangeCursor::new(), u64::MAX);
	assert!(fired.get(), "the flush and eviction never ran between the read and its claim");
	assert_eq!(first, (1..=40).collect::<Vec<_>>(), "the buffer still held row 21 when the scan read it");

	let inside_the_claim = EncodedKeyRange::new(
		Bound::Included(RowKey::encoded(STORAGE, RESUMED)),
		RowKey::full_scan(STORAGE).encode().end,
	);
	let mut cursor = MultiVersionRangeCursor::new();
	let mut rescan = Vec::new();
	loop {
		let batch = store
			.range_next(
				&system_ctx(),
				&mut cursor,
				inside_the_claim.clone(),
				MultiVersionScope::AsOf {
					read: CommitVersion(u64::MAX),
				},
				2,
			)
			.unwrap();
		rescan.extend(batch.items.into_iter().map(|row| row.key));
		if !batch.has_more {
			break;
		}
	}
	assert_eq!(
		rows_of(rescan),
		(1..=RESUMED).collect::<Vec<_>>(),
		"a claim published from a read older than the eviction hides a row every tier now agrees exists"
	);
}

#[test]
fn flushed_writes_that_fill_ram_to_its_limit_never_lock_out_a_claim() {
	let (store, _g) = StandardMultiStore::testing_memory_with_persistent_sqlite_tiers(
		MultiPointConfig::testing(),
		MultiRangeConfig {
			total_bytes: Some(ByteSize::from_kib(16)),
			shards: 1,
			..MultiRangeConfig::testing()
		},
	);
	store.set_wal_checkpoint(Arc::new(NoWalCheckpoint));
	let budget = |store: &StandardMultiStore| {
		let shards = store.range_shard_metrics();
		assert_eq!(shards.len(), 1, "the fill and the claim must charge the same budget");
		(shards[0].used.as_bytes(), shards[0].limit.as_bytes(), shards[0].counters.materializes)
	};

	for n in TARGETS_CLAIM {
		commit_row(&store, n, 1);
	}
	store.flush_all_blocking();

	commit_row(&store, FILL, 2);
	store.flush_all_blocking();
	let (first, _, _) = budget(&store);
	commit_row(&store, FILL + 1, 3);
	store.flush_all_blocking();
	let (second, limit, _) = budget(&store);
	let row = second - first;
	assert!(row > 0, "flushed writes must land in ram, or nothing fills it and the test proves nothing");
	let fill = (limit - second) / row;
	for n in 0..fill {
		commit_row(&store, FILL + 2 + n, 4 + n);
	}
	store.flush_all_blocking();
	let (_, _, before) = budget(&store);

	let targets = EncodedKeyRange::new(
		Bound::Included(RowKey::encoded(STORAGE, *TARGETS_CLAIM.end())),
		Bound::Included(RowKey::encoded(STORAGE, *TARGETS_CLAIM.start())),
	);
	let mut cursor = MultiVersionRangeCursor::new();
	let mut seen = Vec::new();
	loop {
		let batch = store
			.range_next(
				&system_ctx(),
				&mut cursor,
				targets.clone(),
				MultiVersionScope::AsOf {
					read: CommitVersion(u64::MAX),
				},
				2,
			)
			.unwrap();
		seen.extend(batch.items.into_iter().map(|row| row.key));
		if !batch.has_more {
			break;
		}
	}
	assert_eq!(rows_of(seen), TARGETS_CLAIM.collect::<Vec<_>>(), "the scan must read every target row");

	let (_, _, after) = budget(&store);
	assert!(
		after > before,
		"a ram tier held at its limit by flushed writes refused the claim, so coverage is never proven again"
	);
}

fn rows_between(store: &StandardMultiStore, rows: RangeInclusive<u64>) -> Vec<u64> {
	let range = EncodedKeyRange::new(
		Bound::Included(RowKey::encoded(STORAGE, *rows.end())),
		Bound::Included(RowKey::encoded(STORAGE, *rows.start())),
	);
	let mut cursor = MultiVersionRangeCursor::new();
	let mut seen = Vec::new();
	loop {
		let batch = store
			.range_next(
				&system_ctx(),
				&mut cursor,
				range.clone(),
				MultiVersionScope::AsOf {
					read: CommitVersion(u64::MAX),
				},
				2,
			)
			.unwrap();
		seen.extend(batch.items.into_iter().map(|row| row.key));
		if !batch.has_more {
			break;
		}
	}
	rows_of(seen)
}

#[test]
fn an_idle_flush_tick_frees_ram_that_claims_filled_to_its_limit() {
	let (store, _g) = StandardMultiStore::testing_memory_with_persistent_sqlite_tiers(
		MultiPointConfig::testing(),
		MultiRangeConfig {
			total_bytes: Some(ByteSize::from_kib(16)),
			shards: 1,
			..MultiRangeConfig::testing()
		},
	);
	store.set_wal_checkpoint(Arc::new(NoWalCheckpoint));
	let shard = |store: &StandardMultiStore| {
		let shards = store.range_shard_metrics();
		assert_eq!(shards.len(), 1, "the fillers and the targets must charge the same budget");
		shards[0]
	};

	for n in FILLERS.chain(TARGETS_IDLE) {
		commit_row(&store, n, 1);
	}
	store.flush_all_blocking();

	assert_eq!(rows_between(&store, FILLERS), FILLERS.collect::<Vec<_>>(), "the scan must read every filler row");
	let full = shard(&store);
	assert!(
		full.counters.materializes_refused > 0,
		"the fillers must claim ram until a claim is refused, or the tier never reached its limit"
	);

	store.flush_engine
		.as_ref()
		.expect("the store must have a flush engine")
		.sweep_slice(ByteSize::from_bytes(u64::MAX));

	assert_eq!(
		rows_between(&store, TARGETS_IDLE),
		TARGETS_IDLE.collect::<Vec<_>>(),
		"the scan must read every target row"
	);
	assert!(
		shard(&store).counters.materializes > full.counters.materializes,
		"an idle tick left ram full of claims, so no new range is ever cached"
	);
}

use std::collections::HashMap;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::MultiVersionGetPrevious;
use reifydb_model::{
	key::row::partitioned::{PartitionedRowKey, StoragePartitionedRowKey},
	metrics::scan::StoredRowsRead,
};
use reifydb_runtime::{actor::system::ActorSystem, context::clock::Clock, shutdown::Shutdown};
use reifydb_sqlite::{SqliteConfig, SqliteTempPathGuard};
use reifydb_store_commit::{TierBatch, store::CommitStore};
use reifydb_value::value::partition::Partition;

use crate::{
	config::{CommitStoreConfig, MultiStoreConfig, PersistentConfig},
	tier::persistent::sqlite::storage::SqlitePersistentStorage,
};

fn probes(store: &StandardMultiStore) -> (u64, u64) {
	let m = store.persistent_probe_metrics().expect("persistent tier configured");
	(m.persistent_probes.as_u64(), m.persistent_absent.as_u64())
}

fn seed_persistent(store: &StandardMultiStore, entries: Vec<(EncodedKey, Option<CowVec<u8>>)>) {
	let mut batch: TierBatch = HashMap::new();
	for (key, value) in entries {
		batch.entry(classify_key(&key)).or_default().push((key, value));
	}
	store.persistent()
		.expect("persistent tier configured")
		.persist_sweep(vec![(CommitVersion(1), batch)], None)
		.unwrap();
}

fn value(text: &str) -> Option<CowVec<u8>> {
	Some(CowVec::new(text.as_bytes().to_vec()))
}

fn store_over_populated_persistent() -> (StandardMultiStore, SqliteTempPathGuard) {
	let (sqlite_config, guard) = SqliteConfig::in_memory();
	{
		let storage = SqlitePersistentStorage::new(sqlite_config.clone());
		let seeded = RowKey::encoded(STORAGE, 999);
		let mut batch: TierBatch = HashMap::new();
		batch.insert(classify_key(&seeded), vec![(seeded, value("preexisting"))]);
		storage.set_collecting_accepted(CommitVersion(1), batch).unwrap();
		storage.shutdown().unwrap();
	}

	let clock = Clock::testing();
	let actor_system = ActorSystem::testing(clock.clone());
	let spawner = actor_system.spawner();
	let store = StandardMultiStore::new(MultiStoreConfig {
		commit: CommitStoreConfig {
			storage: CommitStore::new(),
		},
		persistent: Some(PersistentConfig::sqlite(sqlite_config)),
		point: Some(MultiPointConfig::testing()),
		range: Some(MultiRangeConfig::testing()),
		spawner,
		clock,
	})
	.unwrap();

	// Without the stop the catch-up rebuild arms the filter mid test and the missing keys never reach sqlite.
	store.filter.as_ref().expect("filter actor started").send(FilterMessage::Shutdown).unwrap();

	assert!(
		!store.persistent().expect("persistent tier configured").filter().metrics().enabled,
		"the filter came up armed over a populated database, so every lookup below is ruled out \
		 before it reaches sqlite and the probe counters measure nothing"
	);
	(store, guard)
}

#[test]
fn a_read_the_commit_buffer_answers_never_counts_a_persistent_probe() {
	let (store, _guard) = StandardMultiStore::testing_memory_with_persistent_sqlite();

	let present = TaggedKey::from(RowKey::new(STORAGE, 1));
	MultiVersionCommit::commit(
		&store,
		cow_vec![Delta::Set {
			key: present.clone(),
			bytes: EncodedBytes(CowVec::new(b"v1".to_vec())),
			pre: SetPre::Unknown,
		}],
		CommitVersion(2),
	)
	.unwrap();
	let removed = TaggedKey::from(RowKey::new(STORAGE, 2));
	MultiVersionCommit::commit(&store, cow_vec![Delta::remove_silent(removed.clone())], CommitVersion(3)).unwrap();

	let before = probes(&store);
	assert!(store.get(&system_ctx(), from_ref(&present), CommitVersion(9)).unwrap().remove(0).is_some());
	assert!(store.get(&system_ctx(), from_ref(&removed), CommitVersion(9)).unwrap().remove(0).is_none());

	assert_eq!(
		probes(&store),
		before,
		"the commit buffer answered both reads, including the tombstoned one. Counting them as \
		 persistent probes inflates the denominator with lookups no filter could ever have \
		 skipped, so the measured absent rate reads lower than the real ceiling"
	);
}

#[test]
fn a_persistent_read_that_finds_a_row_counts_a_probe_but_no_absence() {
	let (store, _guard) = StandardMultiStore::testing_memory_with_persistent_sqlite();

	let k = TaggedKey::from(RowKey::new(STORAGE, 1));
	seed_persistent(&store, vec![(k.encode(), value("resident"))]);

	let before = probes(&store);
	assert!(store.get(&system_ctx(), from_ref(&k), CommitVersion(9)).unwrap().remove(0).is_some());
	assert_eq!(
		probes(&store),
		(before.0 + 1, before.1),
		"a hit must raise the probe count and leave the absent count alone, otherwise the ratio \
		 claims a filter could skip reads that genuinely returned data"
	);
}

#[test]
fn a_persistent_read_that_finds_nothing_counts_a_probe_and_an_absence() {
	let (store, _guard) = store_over_populated_persistent();

	let k = TaggedKey::from(RowKey::new(STORAGE, 77));

	let before = probes(&store);
	assert!(store.get(&system_ctx(), from_ref(&k), CommitVersion(9)).unwrap().remove(0).is_none());
	assert_eq!(
		probes(&store),
		(before.0 + 1, before.1 + 1),
		"an absent point read must raise both counts, otherwise the ceiling on what a filter \
		 could save measures as zero and the decision is made on a number that cannot move"
	);
}

#[test]
fn a_deleted_key_counts_a_probe_and_an_absence() {
	let (store, _guard) = StandardMultiStore::testing_memory_with_persistent_sqlite();

	let k = TaggedKey::from(RowKey::new(STORAGE, 5));
	seed_persistent(&store, vec![(k.encode(), value("doomed"))]);
	seed_persistent(&store, vec![(k.encode(), None)]);

	let before = probes(&store);
	assert!(
		store.get(&system_ctx(), from_ref(&k), CommitVersion(9)).unwrap().remove(0).is_none(),
		"a deleted key reads as no row"
	);
	assert_eq!(
		probes(&store),
		(before.0 + 1, before.1 + 1),
		"the delete removed the row, so sqlite came back with nothing and the read was wasted. \
		 Counting it as a hit would deny a filter a saving it can actually make"
	);
}

#[test]
fn a_batched_read_counts_one_probe_per_key_that_reached_the_persistent_tier() {
	let (store, _guard) = store_over_populated_persistent();

	let resident = TaggedKey::from(RowKey::new(STORAGE, 1));
	let deleted = TaggedKey::from(RowKey::new(STORAGE, 2));
	let missing_a = TaggedKey::from(RowKey::new(STORAGE, 3));
	let missing_b = TaggedKey::from(RowKey::new(STORAGE, 4));
	let buffered = TaggedKey::from(RowKey::new(STORAGE, 5));
	seed_persistent(&store, vec![(resident.encode(), value("resident")), (deleted.encode(), value("doomed"))]);
	seed_persistent(&store, vec![(deleted.encode(), None)]);
	MultiVersionCommit::commit(
		&store,
		cow_vec![Delta::Set {
			key: buffered.clone(),
			bytes: EncodedBytes(CowVec::new(b"buffered".to_vec())),
			pre: SetPre::Unknown,
		}],
		CommitVersion(2),
	)
	.unwrap();

	let before = probes(&store);
	let found = store
		.get_versioned(
			&system_ctx(),
			&[
				resident.encode(),
				deleted.encode(),
				missing_a.encode(),
				missing_b.encode(),
				buffered.encode(),
			],
			CommitVersion(9),
		)
		.unwrap();
	assert_eq!(
		found.values().filter(|result| matches!(result, VersionedGetResult::Value { .. })).count(),
		2,
		"only the resident and the buffered key carry a row"
	);

	assert_eq!(
		probes(&store),
		(before.0 + 4, before.1 + 3),
		"four of the five keys fell through to sqlite and three of those came back with nothing. \
		 The buffered key must not count at all, and the deleted key must count as a wasted probe"
	);
}

#[test]
fn a_previous_version_read_that_reaches_persistent_is_counted() {
	let (store, _guard) = store_over_populated_persistent();

	let k = TaggedKey::from(RowKey::new(STORAGE, 42));

	let before = probes(&store);
	assert!(store.get_previous(&system_ctx(), from_ref(&k), CommitVersion(9)).unwrap().remove(0).is_none());
	assert_eq!(
		probes(&store),
		(before.0 + 1, before.1 + 1),
		"an absent previous-version probe is exactly the sqlite read a filter would skip"
	);
}

#[test]
fn a_store_without_a_persistent_tier_reports_no_probe_metrics() {
	let store = StandardMultiStore::testing_memory();
	assert!(store
		.get(&system_ctx(), from_ref(&TaggedKey::from(RowKey::new(STORAGE, 1))), CommitVersion(9))
		.unwrap()
		.remove(0)
		.is_none());
	assert!(store.persistent_probe_metrics().is_none());
}

#[test]
fn a_paginated_range_over_many_partitions_reaches_every_row() {
	let (store, _guard) = StandardMultiStore::testing_memory_with_persistent_sqlite();

	let mut entries = Vec::new();
	for p in 0u128..64 {
		let scattered = p.wrapping_mul(0x9E3779B97F4A7C15) ^ 0xA5A5_A5A5_A5A5_A5A5;
		let partition = Partition::from_encoded(&scattered.to_be_bytes());
		for r in 0u64..2 {
			let key = TaggedKey::from(PartitionedRowKey::new(STORAGE, partition.clone(), RowNumber(r + 1)));
			entries.push((key.encode(), value("v")));
		}
	}
	seed_persistent(&store, entries);

	let range = PartitionedRowKey::full_scan(STORAGE).encode();
	let collected: Vec<_> = store
		.range(
			&system_ctx(),
			range,
			MultiVersionScope::AsOf {
				read: CommitVersion(9),
			},
			4,
		)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(collected.len(), 128, "a paginated scan across 64 partitions must reach every row");
}

thread_local! {
	static PASS_INTERLOCK: RefCell<Option<Box<dyn Fn()>>> = const { RefCell::new(None) };
	static READ_INTERLOCK: RefCell<Option<Box<dyn Fn()>>> = const { RefCell::new(None) };
}

fn arm_pass_interlock(hook: impl Fn() + 'static) {
	PASS_INTERLOCK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

fn arm_read_interlock(hook: impl Fn() + 'static) {
	READ_INTERLOCK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

pub(crate) fn pass_interlock() {
	let hook = PASS_INTERLOCK.with(|slot| slot.borrow_mut().take());
	if let Some(hook) = hook {
		hook();
	}
}

pub(crate) fn read_interlock() {
	let hook = READ_INTERLOCK.with(|slot| slot.borrow_mut().take());
	if let Some(hook) = hook {
		hook();
	}
}

#[test]
fn a_miss_on_a_volatile_key_does_not_probe_the_persistent_tier() {
	// Without the early return every read of an absent volatile row pays a sqlite lookup that can never hit.
	let (store, _guard) = store_over_populated_persistent();

	let durable = TaggedKey::from(RowKey::new(StorageId::Table(TableId::persistent(77)), 1));
	let before = probes(&store);
	assert!(store.get(&system_ctx(), from_ref(&durable), CommitVersion(9)).unwrap().remove(0).is_none());
	assert!(
		probes(&store).0 > before.0,
		"a miss on a persistent key must reach sqlite, else the check below is vacuous"
	);

	let volatile = TaggedKey::from(RowKey::new(StorageId::Table(TableId::volatile(77)), 1));
	let before = probes(&store);
	assert!(store.get(&system_ctx(), from_ref(&volatile), CommitVersion(9)).unwrap().remove(0).is_none());
	assert_eq!(probes(&store), before, "a volatile row is never on disk, so its miss must stop at the buffer");
}

fn plant_on_disk(store: &StandardMultiStore, storage: StorageId) {
	// A volatile row can never reach sqlite in production; planting one makes a persistent read visible.
	seed_persistent(store, vec![(RowKey::encoded(storage, GHOST), value("on disk"))]);
}

fn commit_rows_to(store: &StandardMultiStore, storage: StorageId, rows: RangeInclusive<u64>, version: u64) {
	let deltas: Vec<Delta> = rows
		.map(|n| Delta::Set {
			key: TaggedKey::from(RowKey::new(storage, n)),
			bytes: EncodedBytes(CowVec::new(format!("v{n}").into_bytes())),
			pre: SetPre::Unknown,
		})
		.collect();
	MultiVersionCommit::commit(store, CowVec::new(deltas), CommitVersion(version)).unwrap();
}

fn forward_rows(store: &StandardMultiStore, storage: StorageId, batch_size: u64) -> Vec<u64> {
	let mut cursor = MultiVersionRangeCursor::new();
	let mut seen = Vec::new();
	loop {
		let batch = store
			.range_next(
				&system_ctx(),
				&mut cursor,
				RowKey::full_scan(storage).encode(),
				MultiVersionScope::AsOf {
					read: CommitVersion(9),
				},
				batch_size,
			)
			.unwrap();
		seen.extend(batch.items.iter().map(|row| row.key.clone()));
		if !batch.has_more {
			return rows_of(seen);
		}
	}
}

fn reverse_rows(store: &StandardMultiStore, storage: StorageId, batch_size: u64) -> Vec<u64> {
	let mut cursor = MultiVersionRangeCursor::new();
	let mut seen = Vec::new();
	loop {
		let batch = store
			.range_rev_next(
				&system_ctx(),
				&mut cursor,
				RowKey::full_scan(storage).encode(),
				MultiVersionScope::AsOf {
					read: CommitVersion(9),
				},
				batch_size,
			)
			.unwrap();
		seen.extend(batch.items.iter().map(|row| row.key.clone()));
		if !batch.has_more {
			return rows_of(seen);
		}
	}
}

fn typed_rows(store: &StandardMultiStore, storage: StorageId, batch_size: u64) -> Vec<u64> {
	let mut cursor = RowRangeCursor::default();
	let mut seen = Vec::new();
	loop {
		let batch = store
			.range_next_row(
				&system_ctx(),
				&mut cursor,
				storage,
				Bound::Unbounded,
				Bound::Unbounded,
				MultiVersionScope::AsOf {
					read: CommitVersion(9),
				},
				batch_size,
			)
			.unwrap();
		seen.extend(batch.items.iter().map(|item| item.key.row().0));
		if !batch.has_more {
			seen.sort_unstable();
			return seen;
		}
	}
}

fn latest_rows(store: &StandardMultiStore, storage: StorageId) -> Vec<u64> {
	let batch = scan_tiers_latest(
		&system_ctx(),
		Some(&store.commit),
		store.persistent(),
		RowKey::full_scan(storage).encode(),
		MultiVersionScope::AsOf {
			read: CommitVersion(9),
		},
		Keys::new(WHOLE_SCAN as usize),
	)
	.unwrap();
	rows_of(batch.items.into_iter().map(|row| row.key).collect())
}

fn range_cache_activity(store: &StandardMultiStore) -> (u64, usize, usize) {
	let shards = store.range_shard_metrics();
	(
		shards.iter()
			.map(|shard| shard.counters.hits + shard.counters.misses + shard.counters.materializes)
			.sum(),
		shards.iter().map(|shard| shard.partitions).sum(),
		shards.iter().map(|shard| shard.entries).sum(),
	)
}

#[test]
fn a_scan_of_a_volatile_object_does_not_probe_the_persistent_tier() {
	// Without the skip every scan of a volatile object pays a sqlite range read that can never return a row.
	let (store, _guard) = store_over_populated_persistent();
	plant_on_disk(&store, DURABLE);
	plant_on_disk(&store, VOLATILE);

	assert_eq!(
		forward_rows(&store, DURABLE, WHOLE_SCAN),
		vec![GHOST],
		"a persistent scan must read the planted row, else the check below is vacuous"
	);
	assert_eq!(
		forward_rows(&store, VOLATILE, WHOLE_SCAN),
		Vec::<u64>::new(),
		"a volatile scan must stop at the buffer and never see what sits in sqlite"
	);
}

#[test]
fn a_reverse_scan_of_a_volatile_object_does_not_probe_the_persistent_tier() {
	// Without the skip every reverse scan of a volatile object pays a sqlite range read that can never return a
	// row.
	let (store, _guard) = store_over_populated_persistent();
	plant_on_disk(&store, DURABLE);
	plant_on_disk(&store, VOLATILE);

	assert_eq!(
		reverse_rows(&store, DURABLE, WHOLE_SCAN),
		vec![GHOST],
		"a persistent reverse scan must read the planted row, else the check below is vacuous"
	);
	assert_eq!(
		reverse_rows(&store, VOLATILE, WHOLE_SCAN),
		Vec::<u64>::new(),
		"a volatile reverse scan must stop at the buffer and never see what sits in sqlite"
	);
}

#[test]
fn a_row_scan_of_a_volatile_object_does_not_probe_the_persistent_tier() {
	// Without the skip the typed row scan of a volatile object still reads sqlite on every pass.
	let (store, _guard) = store_over_populated_persistent();
	plant_on_disk(&store, DURABLE);
	plant_on_disk(&store, VOLATILE);

	assert_eq!(
		typed_rows(&store, DURABLE, WHOLE_SCAN),
		vec![GHOST],
		"a persistent row scan must read the planted row, else the check below is vacuous"
	);
	assert_eq!(
		typed_rows(&store, VOLATILE, WHOLE_SCAN),
		Vec::<u64>::new(),
		"a volatile row scan must stop at the buffer and never see what sits in sqlite"
	);
}

#[test]
fn a_latest_scan_of_a_volatile_object_does_not_probe_the_persistent_tier() {
	// Without the skip the tier scan used at startup reads sqlite for an object that is never on disk.
	let (store, _guard) = store_over_populated_persistent();
	plant_on_disk(&store, DURABLE);
	plant_on_disk(&store, VOLATILE);

	assert_eq!(
		latest_rows(&store, DURABLE),
		vec![GHOST],
		"a persistent latest scan must read the planted row, else the check below is vacuous"
	);
	assert_eq!(
		latest_rows(&store, VOLATILE),
		Vec::<u64>::new(),
		"a volatile latest scan must stop at the buffer and never see what sits in sqlite"
	);
}

#[test]
fn a_scan_of_a_volatile_object_leaves_nothing_in_the_range_cache() {
	// Without the skip each volatile scan stores an empty span that no commit withdraws any more.
	let (store, _guard) = store_over_populated_persistent();
	plant_on_disk(&store, DURABLE);

	let before = range_cache_activity(&store);
	forward_rows(&store, DURABLE, WHOLE_SCAN);
	assert_ne!(
		range_cache_activity(&store),
		before,
		"a persistent scan must touch the range cache, else the check below is vacuous"
	);

	let before = range_cache_activity(&store);
	forward_rows(&store, VOLATILE, WHOLE_SCAN);
	reverse_rows(&store, VOLATILE, WHOLE_SCAN);
	assert_eq!(
		range_cache_activity(&store),
		before,
		"a volatile scan must neither ask the range cache nor store a span in it"
	);
}

#[test]
fn a_scan_of_a_volatile_object_returns_every_buffered_row() {
	// Without the buffer walk running to its end a volatile scan that skips sqlite stops early or drops rows.
	let (store, _guard) = store_over_populated_persistent();
	plant_on_disk(&store, VOLATILE);
	commit_rows_to(&store, VOLATILE, 1..=5, 2);
	commit_rows_to(&store, VOLATILE, 20..=(20 + 2 * TIER_SCAN_CHUNK_SIZE as u64), 3);

	let mut expected: Vec<u64> = (1..=5).collect();
	expected.extend(20..=(20 + 2 * TIER_SCAN_CHUNK_SIZE as u64));

	assert_eq!(forward_rows(&store, VOLATILE, 2), expected, "a forward scan must return exactly the buffered rows");
	assert_eq!(reverse_rows(&store, VOLATILE, 2), expected, "a reverse scan must return exactly the buffered rows");
	assert_eq!(typed_rows(&store, VOLATILE, 2), expected, "a row scan must return exactly the buffered rows");
	assert_eq!(latest_rows(&store, VOLATILE).len(), expected.len().min(WHOLE_SCAN as usize));
}

fn partition(name: &str) -> Partition {
	Partition::from_encoded(name.as_bytes())
}

fn write_partitioned(store: &StandardMultiStore, name: &str, row: u64, version: u64, text: Option<&str>) {
	let key = TaggedKey::from(PartitionedRowKey::new(STORAGE, partition(name), RowNumber(row)));
	let delta = match text {
		Some(text) => Delta::Set {
			key,
			bytes: EncodedBytes(CowVec::new(text.as_bytes().to_vec())),
			pre: SetPre::Unknown,
		},
		None => Delta::remove_silent(key),
	};
	MultiVersionCommit::commit(store, cow_vec![delta], CommitVersion(version)).unwrap();
}

type NewestRow = Option<(u64, u64, Vec<u8>)>;

fn newest_together(store: &StandardMultiStore, names: &[&str], read: u64) -> Vec<NewestRow> {
	let partitions: Vec<Partition> = names.iter().map(|name| partition(name)).collect();
	let scope = MultiVersionScope::AsOf {
		read: CommitVersion(read),
	};
	store.newest_partitioned_rows(&system_ctx(), STORAGE, &partitions, scope)
		.unwrap()
		.into_iter()
		.map(|row| row.map(|row| (row.key.row().0, row.version.0, row.bytes.as_slice().to_vec())))
		.collect()
}

fn newest_alone(store: &StandardMultiStore, name: &str, read: u64) -> NewestRow {
	let key = |row: u64| StoragePartitionedRowKey::new(partition(name), RowNumber(row));
	let scope = MultiVersionScope::AsOf {
		read: CommitVersion(read),
	};
	let (start, end) = (Bound::Included(key(u64::MAX)), Bound::Included(key(0)));
	store.range_partitioned_row(&system_ctx(), STORAGE, start, end, scope, 1)
		.next()
		.transpose()
		.unwrap()
		.map(|row| (row.key.row().0, row.version.0, row.bytes.as_slice().to_vec()))
}

fn partitions_over_both_tiers() -> (StandardMultiStore, SqliteTempPathGuard) {
	let (store, guard) = store_without_read_tier();
	for name in ["disk", "above", "rewritten", "top gone", "all gone"] {
		write_partitioned(&store, name, 1, 1, Some("old"));
		write_partitioned(&store, name, 2, 2, Some("newer"));
	}
	flush(&store, CommitVersion(2));
	write_partitioned(&store, "above", 3, 3, Some("newest"));
	write_partitioned(&store, "rewritten", 2, 3, Some("rewritten"));
	write_partitioned(&store, "top gone", 2, 3, None);
	write_partitioned(&store, "all gone", 1, 3, None);
	write_partitioned(&store, "all gone", 2, 3, None);
	write_partitioned(&store, "buffer", 5, 3, Some("only buffered"));
	write_partitioned(&store, "buffer", 6, 4, Some("too new"));
	(store, guard)
}

#[test]
fn the_newest_rows_of_many_partitions_equal_one_read_per_partition() {
	// A deleted or too new top row must yield the row below it, never none and never the deleted one.
	let (store, _guard) = partitions_over_both_tiers();
	let names = ["top gone", "missing", "buffer", "disk", "rewritten", "all gone", "above", "disk"];

	for read in 2..=4 {
		let alone: Vec<NewestRow> = names.iter().map(|name| newest_alone(&store, name, read)).collect();
		assert_eq!(newest_together(&store, &names, read), alone, "read at version {read}");
	}
	assert_eq!(
		newest_together(&store, &names, 3),
		[
			Some((1, 1, b"old".to_vec())),
			None,
			Some((5, 3, b"only buffered".to_vec())),
			Some((2, 2, b"newer".to_vec())),
			Some((2, 3, b"rewritten".to_vec())),
			None,
			Some((3, 3, b"newest".to_vec())),
			Some((2, 2, b"newer".to_vec())),
		]
	);
	assert!(newest_together(&store, &[], 3).is_empty());
}

#[test]
fn the_newest_rows_of_many_partitions_read_one_stored_row_each() {
	// Without a stop per partition the read walks every old row of a partition to find its newest.
	let (store, _guard) = store_without_read_tier();
	let names = ["a", "b", "c", "d"];
	for name in names {
		for row in 1..=50 {
			write_partitioned(&store, name, row, 1, Some("row"));
		}
	}
	flush(&store, CommitVersion(1));

	let read = StoredRowsRead::sample();
	let newest = newest_together(&store, &names, 1);
	assert_eq!(read.since(), names.len() as u64);
	assert!(newest.iter().all(|row| row.as_ref().is_some_and(|(row, _, _)| *row == 50)));
}

#[test]
fn the_newest_rows_survive_a_flush_that_lands_between_the_two_tiers() {
	// A row moved to disk after the buffer was read and before the disk was must still be found.
	let (store, _guard) = store_without_read_tier();
	for name in ["a", "b", "c"] {
		write_partitioned(&store, name, 1, 1, Some("old"));
	}
	flush(&store, CommitVersion(1));
	for name in ["a", "b", "c"] {
		write_partitioned(&store, name, 2, 2, Some("new"));
	}
	let fired = Rc::new(Cell::new(false));
	{
		let store = store.clone();
		let fired = fired.clone();
		arm_pass_interlock(move || {
			flush(&store, CommitVersion(2));
			fired.set(true);
		});
	}

	let newest = newest_together(&store, &["a", "b", "c"], 2);

	assert!(fired.get(), "the flush never ran between the tiers, so nothing moved under the read");
	assert_eq!(newest, vec![Some((2, 2, b"new".to_vec())); 3]);
}

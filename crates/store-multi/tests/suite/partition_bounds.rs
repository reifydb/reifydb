// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![allow(clippy::disallowed_methods)]

use std::{ops::Bound, sync::Arc};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::bytes::EncodedBytes,
};
use reifydb_core::interface::store::MultiVersionCommit;
use reifydb_model::{
	common::CommitVersion,
	delta::{Delta, SetPre},
	interface::catalog::{id::buffer::RingBufferId, storage::StorageId},
	key::{any::TaggedKey, row::partitioned::PartitionedRowKey},
	lifecycle::floor::FlushFloor,
};
use reifydb_runtime::{
	actor::system::ActorSystem,
	context::{RuntimeContext, clock::Clock, transaction::TransactionContext},
	pool::{PoolConfig, Pools},
};
use reifydb_sqlite::{SqliteConfig, SqliteTempPathGuard};
use reifydb_store_commit::{MultiVersionScope, store::CommitStore};
use reifydb_store_multi::{
	config::{CommitStoreConfig, MultiStoreConfig, PersistentConfig},
	store::StandardMultiStore,
	tier::{point::MultiPointConfig, range::MultiRangeConfig},
};
use reifydb_value::{
	util::cowvec::CowVec,
	value::{partition::Partition, row_number::RowNumber},
};

use crate::common::without_wal;

const SCOPE: MultiVersionScope = MultiVersionScope::AsOf {
	read: CommitVersion(1),
};

struct FixedFlushFloor(CommitVersion);

impl FlushFloor for FixedFlushFloor {
	fn floor(&self) -> CommitVersion {
		self.0
	}
}

fn storage() -> StorageId {
	StorageId::RingBuffer(RingBufferId::persistent(1))
}

fn key(partition: u128, row: u64) -> EncodedKey {
	PartitionedRowKey::encoded(storage(), Partition::from_encoded(&partition.to_be_bytes()), RowNumber(row))
}

fn prefix(partition: u128) -> EncodedKey {
	match PartitionedRowKey::partition_range(storage(), Partition::from_encoded(&partition.to_be_bytes()))
		.encode()
		.start
	{
		Bound::Included(key) | Bound::Excluded(key) => key,
		Bound::Unbounded => panic!("a partition range has no start bound"),
	}
}

fn flushed_store(partitions: u128, rows: u64) -> (StandardMultiStore, SqliteTempPathGuard) {
	// Every row is flushed, otherwise the reads below are answered from memory and never reach sqlite.
	let pools = Pools::new(PoolConfig::default());
	let actor_system = ActorSystem::new(pools, Clock::testing());
	let spawner = actor_system.spawner();
	std::mem::forget(actor_system);
	let (sqlite_config, guard) = SqliteConfig::in_memory();
	let store = without_wal(
		StandardMultiStore::new(MultiStoreConfig {
			commit: CommitStoreConfig {
				storage: CommitStore::new(),
			},
			point: Some(MultiPointConfig::testing()),
			range: Some(MultiRangeConfig::testing()),
			persistent: Some(PersistentConfig::sqlite(sqlite_config)),
			spawner,
			clock: Clock::Real,
		})
		.unwrap(),
	);
	let mut deltas = Vec::new();
	for partition in 1..=partitions {
		for row in 1..=rows {
			deltas.push(Delta::Set {
				key: TaggedKey::from(PartitionedRowKey::new(
					storage(),
					Partition::from_encoded(&partition.to_be_bytes()),
					RowNumber(row),
				)),
				bytes: EncodedBytes(CowVec::new(vec![1])),
				pre: SetPre::Unknown,
			});
		}
	}
	MultiVersionCommit::commit(&store, CowVec::new(deltas), CommitVersion(1)).unwrap();
	store.set_flush_floor(Arc::new(FixedFlushFloor(CommitVersion(1))));
	store.flush_pending_blocking();
	(store, guard)
}

fn read(store: &StandardMultiStore, range: EncodedKeyRange, reverse: bool) -> Vec<EncodedKey> {
	let ctx = Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)));
	let rows = if reverse {
		store.range_rev(&ctx, range, SCOPE, 4).collect::<Result<Vec<_>, _>>().unwrap()
	} else {
		store.range(&ctx, range, SCOPE, 4).collect::<Result<Vec<_>, _>>().unwrap()
	};
	rows.into_iter().map(|row| row.key.encode()).collect()
}

fn within(key: &EncodedKey, start: &Bound<EncodedKey>, end: &Bound<EncodedKey>) -> bool {
	let after_start = match start {
		Bound::Included(start) => key >= start,
		Bound::Excluded(start) => key > start,
		Bound::Unbounded => true,
	};
	let before_end = match end {
		Bound::Included(end) => key <= end,
		Bound::Excluded(end) => key < end,
		Bound::Unbounded => true,
	};
	after_start && before_end
}

fn assert_matches_the_filtered_full_read(store: &StandardMultiStore, start: Bound<EncodedKey>, end: Bound<EncodedKey>) {
	let every = read(store, PartitionedRowKey::full_scan(storage()).encode(), false);
	let mut expected: Vec<EncodedKey> = every.into_iter().filter(|key| within(key, &start, &end)).collect();
	assert_eq!(
		read(store, EncodedKeyRange::new(start.clone(), end.clone()), false),
		expected,
		"forward read of {start:?}..{end:?}"
	);
	expected.reverse();
	assert_eq!(
		read(store, EncodedKeyRange::new(start.clone(), end.clone()), true),
		expected,
		"reverse read of {start:?}..{end:?}"
	);
}

#[test]
fn a_read_bounded_by_rows_of_one_partition_returns_exactly_the_rows_between_them() {
	// A row bound that is off by one, or whose included and excluded ends are swapped, drops or repeats
	// a row at every resume of a ring scan; the full read filtered by key order is the reference.
	let (store, _guard) = flushed_store(3, 10);
	for row in [0u64, 1, 5, 10, 11] {
		for end in [Bound::Included(key(2, row)), Bound::Excluded(key(2, row))] {
			assert_matches_the_filtered_full_read(&store, Bound::Included(prefix(2)), end);
		}
	}
	for (first, last) in [(8u64, 3u64), (10, 1), (5, 5), (11, 0)] {
		for start in [Bound::Included(key(2, first)), Bound::Excluded(key(2, first))] {
			for end in [Bound::Included(key(2, last)), Bound::Excluded(key(2, last))] {
				assert_matches_the_filtered_full_read(&store, start.clone(), end);
			}
		}
	}
}

#[test]
fn a_read_across_several_partitions_returns_exactly_their_rows() {
	// A partition bound that lands one partition off loses or adds a whole partition of rows.
	let (store, _guard) = flushed_store(9, 3);
	let mut prefixes: Vec<EncodedKey> = (1..=9).map(prefix).collect();
	prefixes.sort();
	assert_matches_the_filtered_full_read(
		&store,
		Bound::Included(prefixes[3].clone()),
		Bound::Excluded(prefixes[6].clone()),
	);
	assert_matches_the_filtered_full_read(
		&store,
		Bound::Excluded(prefixes[3].clone()),
		Bound::Included(prefixes[6].clone()),
	);
	let mut keys: Vec<EncodedKey> =
		(1..=9).flat_map(|partition| (1..=3).map(move |row| key(partition, row))).collect();
	keys.sort();
	assert_matches_the_filtered_full_read(
		&store,
		Bound::Excluded(keys[10].clone()),
		Bound::Excluded(prefixes[6].clone()),
	);
	assert_matches_the_filtered_full_read(
		&store,
		Bound::Included(prefixes[3].clone()),
		Bound::Included(keys[19].clone()),
	);
}

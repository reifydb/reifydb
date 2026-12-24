// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// Storage-layer coverage for the PartitionedSource keyspace: a partitioned row must route to its owner's own partsource
// table, never to the multi table.

#![allow(clippy::disallowed_methods)]

use std::{slice::from_ref, sync::Arc};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::interface::store::{EntryKind, EntryLayout, MultiVersionCommit, MultiVersionGet};
use reifydb_model::{
	common::CommitVersion,
	delta::{Delta, SetPre},
	interface::catalog::{id::object::TableId, storage::StorageId},
	key::{any::TaggedKey, row::partitioned::PartitionedRowKey},
	lifecycle::floor::FlushFloor,
	partition::partition_of_exact_values,
};
use reifydb_runtime::{
	actor::system::ActorSystem,
	context::{RuntimeContext, clock::Clock, transaction::TransactionContext},
	pool::{PoolConfig, Pools},
};
use reifydb_sqlite::SqliteConfig;
use reifydb_store_commit::{MultiVersionScope, store::CommitStore};
use reifydb_store_multi::{
	config::{CommitStoreConfig, MultiStoreConfig, PersistentConfig},
	store::StandardMultiStore,
	tier::{TierStorage, point::MultiPointConfig, range::MultiRangeConfig},
};
use reifydb_value::{
	util::cowvec::CowVec,
	value::{Value, row_number::RowNumber},
};

use crate::common::without_wal;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn encoded_bytes(bytes: &[u8]) -> EncodedBytes {
	EncodedBytes(CowVec::new(bytes.to_vec()))
}

struct FixedFlushFloor(CommitVersion);

impl FlushFloor for FixedFlushFloor {
	fn floor(&self) -> CommitVersion {
		self.0
	}
}

#[test]
fn partitioned_rows_route_to_partsource_across_tiers() {
	// A missing partitioned arm in range classification routes range reads to the multi table, which
	// is empty after a flush, so the flushed rows would silently disappear from the scan.
	let pools = Pools::new(PoolConfig::default());
	let actor_system = ActorSystem::new(pools, Clock::testing());
	let spawner = actor_system.spawner();
	std::mem::forget(actor_system);
	let (sqlite_config, _guard) = SqliteConfig::in_memory();
	let store = StandardMultiStore::new(MultiStoreConfig {
		commit: CommitStoreConfig {
			storage: CommitStore::new(),
		},
		point: Some(MultiPointConfig::testing()),
		range: Some(MultiRangeConfig::testing()),
		persistent: Some(PersistentConfig::sqlite(sqlite_config)),
		spawner,
		clock: Clock::Real,
	})
	.unwrap();
	let store = without_wal(store);

	let storage = StorageId::Table(TableId::persistent(1));
	let us = partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap();
	let eu = partition_of_exact_values(&[Value::Utf8("eu".to_string())]).unwrap();
	let k_us1 = TaggedKey::from(PartitionedRowKey::new(storage, us.clone(), RowNumber(1)));
	let k_eu2 = TaggedKey::from(PartitionedRowKey::new(storage, eu, RowNumber(2)));
	let k_us3 = TaggedKey::from(PartitionedRowKey::new(storage, us.clone(), RowNumber(3)));

	MultiVersionCommit::commit(
		&store,
		CowVec::new(vec![
			Delta::Set {
				key: k_us1.clone(),
				bytes: encoded_bytes(b"a"),
				pre: SetPre::Unknown,
			},
			Delta::Set {
				key: k_eu2.clone(),
				bytes: encoded_bytes(b"b"),
				pre: SetPre::Unknown,
			},
		]),
		CommitVersion(1),
	)
	.unwrap();
	// Pin the eviction cutoff at v1 so the flush actually moves the v1 rows to the persistent tier.
	store.set_flush_floor(Arc::new(FixedFlushFloor(CommitVersion(1))));
	store.flush_pending_blocking();

	// This third row is deliberately left unflushed so the reads below straddle both tiers.
	MultiVersionCommit::commit(
		&store,
		CowVec::new(vec![Delta::Set {
			key: k_us3.clone(),
			bytes: encoded_bytes(b"c"),
			pre: SetPre::Unknown,
		}]),
		CommitVersion(2),
	)
	.unwrap();

	let scope = MultiVersionScope::AsOf {
		read: CommitVersion(2),
	};

	let all: Vec<_> = store
		.range(&system_ctx(), PartitionedRowKey::full_scan(storage).encode(), scope, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(all.len(), 3, "full-object range must return flushed + buffered partitioned rows across tiers");

	let us_rows: Vec<_> = store
		.range(&system_ctx(), PartitionedRowKey::partition_range(storage, us).encode(), scope, 1024)
		.collect::<Result<Vec<_>, _>>()
		.unwrap();
	assert_eq!(us_rows.len(), 2, "us partition range must return only us rows across tiers");

	assert!(
		store.get(&system_ctx(), from_ref(&k_us1), CommitVersion(2)).unwrap().remove(0).is_some(),
		"flushed partitioned row readable via point get"
	);
	assert!(
		store.get(&system_ctx(), from_ref(&k_us3), CommitVersion(2)).unwrap().remove(0).is_some(),
		"buffered partitioned row readable via point get"
	);

	let persistent = store.persistent().expect("persistent tier configured");
	assert!(
		persistent
			.get(
				&system_ctx(),
				EntryKind::PartitionedSource(storage, EntryLayout::Row),
				std::slice::from_ref(&k_us1.encode().as_ref()),
				CommitVersion(2)
			)
			.unwrap()
			.remove(0)
			.value()
			.is_some(),
		"flushed partitioned row must live in the partsource_<storage> table"
	);
	assert!(
		persistent
			.get(
				&system_ctx(),
				EntryKind::Multi,
				std::slice::from_ref(&k_us1.encode().as_ref()),
				CommitVersion(2)
			)
			.unwrap()
			.remove(0)
			.value()
			.is_none(),
		"partitioned row must NOT be in the multi table"
	);
}

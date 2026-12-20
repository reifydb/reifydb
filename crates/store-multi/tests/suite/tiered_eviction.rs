// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Flush+evict (RAM-bounding) behaviour through the full StandardMultiStore: at flush floor W the sweep
//! persists the latest-<=W value of persistent objects and drops all <=W versions from the commit tier,
//! so snapshots older than W are deliberately not preserved.

use std::{collections::HashMap, slice::from_ref, sync::Arc};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	common::CommitVersion,
	delta::{Delta, SetPre},
	interface::{
		catalog::{id::object::TableId, storage::StorageId},
		store::{EntryKind, EntryLayout, MultiVersionCommit, MultiVersionGet},
	},
	key::{any::TaggedKey, row::RowKey},
	lifecycle::floor::FlushFloor,
};
use reifydb_runtime::{
	actor::system::ActorSystem,
	context::{RuntimeContext, clock::Clock, transaction::TransactionContext},
	pool::{PoolConfig, Pools},
};
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_store_commit::{MultiVersionScope, VersionedGetResult, store::CommitStore};
use reifydb_store_multi::{
	config::{CommitStoreConfig, MultiStoreConfig, PersistentConfig},
	flush::ObjectPersistence,
	store::StandardMultiStore,
	tier::{TierStorage, point::MultiPointConfig, range::MultiRangeConfig},
};
use reifydb_value::{cow_vec, util::cowvec::CowVec, value::duration::Duration};

use crate::common::without_wal;

const STORAGE: StorageId = StorageId::Table(TableId(1));

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn store_with_persistent() -> (StandardMultiStore, SqliteTempPathGuard) {
	let (store, guard) = StandardMultiStore::testing_memory_with_persistent_sqlite();
	(without_wal(store), guard)
}

fn store_with_fast_flush() -> (StandardMultiStore, SqliteTempPathGuard) {
	// The flush engine is wired so a set flush floor plus flush_pending_blocking drives the genuine sweep.
	let pools = Pools::new(PoolConfig::default());
	let clock = Clock::Real;
	let actor_system = ActorSystem::new(pools, clock.clone());
	let spawner = actor_system.spawner();
	std::mem::forget(actor_system);
	let (persistent, guard) = PersistentConfig::sqlite_in_memory();
	let store = StandardMultiStore::new(MultiStoreConfig {
		commit: CommitStoreConfig {
			storage: CommitStore::new(),
		},
		point: Some(MultiPointConfig::testing()),
		range: Some(MultiRangeConfig::testing()),
		persistent: Some(persistent),
		spawner,
		clock,
	})
	.unwrap();
	(without_wal(store), guard)
}

fn row_key(row: u64) -> TaggedKey {
	RowKey::new(STORAGE, row).into()
}

fn commit(store: &StandardMultiStore, k: &TaggedKey, version: u64, value: &str) {
	MultiVersionCommit::commit(
		store,
		cow_vec![Delta::Set {
			key: k.clone(),
			bytes: EncodedBytes(CowVec::new(value.as_bytes().to_vec())),
			pre: SetPre::Unknown,
		}],
		CommitVersion(version),
	)
	.unwrap();
}

fn stored_versions(
	commit: &CommitStore,
	kind: EntryKind,
	k: &TaggedKey,
	written: impl IntoIterator<Item = u64>,
) -> usize {
	written.into_iter()
		.filter(|v| {
			matches!(
				commit.get(kind, k.encode().as_ref(), CommitVersion(*v)),
				VersionedGetResult::Value { version, .. } if version == CommitVersion(*v)
			)
		})
		.count()
}

fn get(store: &StandardMultiStore, k: &TaggedKey, version: u64) -> Option<Vec<u8>> {
	store.get(&system_ctx(), from_ref(k), CommitVersion(version)).unwrap().remove(0).map(|r| r.bytes.to_vec())
}

fn scan_keys(store: &StandardMultiStore, version: u64) -> Vec<(Vec<u8>, Vec<u8>)> {
	store.range(
		&system_ctx(),
		RowKey::full_scan(STORAGE).encode(),
		MultiVersionScope::AsOf {
			read: CommitVersion(version),
		},
		1024,
	)
	.collect::<Result<Vec<_>, _>>()
	.unwrap()
	.into_iter()
	.map(|r| (r.key.encode().to_vec(), r.bytes.to_vec()))
	.collect()
}

struct NonePersistent;
impl ObjectPersistence for NonePersistent {
	fn is_persistent(&self, _storage: StorageId) -> bool {
		false
	}
}

fn sweep_through_store(store: &StandardMultiStore, cutoff: CommitVersion, persistent_object: bool) {
	if !persistent_object {
		store.set_row_settings_provider(Arc::new(NonePersistent));
	}
	store.set_flush_floor(Arc::new(StaticFlushFloor(cutoff)));
	store.flush_pending_blocking();
}

#[test]
fn eviction_persists_latest_below_w_and_drops_them_from_commit_tier() {
	// Reads must stay correct across the tier boundary the sweep introduces.
	let (store, _guard) = store_with_persistent();
	let kind = EntryKind::Source(STORAGE, EntryLayout::Row);
	let k = row_key(1);

	commit(&store, &k, 1, "v1");
	commit(&store, &k, 2, "v2");
	commit(&store, &k, 3, "v3");

	let commit_tier = store.commit();
	let entries_before = commit_tier.resident_entries(kind);
	let versions_before = stored_versions(commit_tier, kind, &k, 1..=3);
	assert_eq!(entries_before, 3, "every version of the key is counted");
	assert_eq!(versions_before, 3, "v1 and v2 are historical behind the current v3");

	sweep_through_store(&store, CommitVersion(2), true);

	let persistent = store.persistent().unwrap();
	assert!(
		matches!(
			persistent
				.get(&system_ctx(), kind, std::slice::from_ref(&k.encode().as_ref()), CommitVersion(2))
				.unwrap()
				.remove(0),
			VersionedGetResult::Value { .. }
		),
		"v2 must be persisted"
	);

	assert_eq!(commit_tier.resident_entries(kind), 1, "only v3 is still counted");
	assert_eq!(
		stored_versions(commit_tier, kind, &k, 1..=3),
		1,
		"v1/v2 dropped from the commit tier's history, leaving only the current v3"
	);
	assert!(
		matches!(commit_tier.get(kind, k.encode().as_ref(), CommitVersion(2)), VersionedGetResult::NotFound),
		"the commit tier must not answer for an evicted version"
	);

	assert_eq!(
		commit_tier.get(kind, k.encode().as_ref(), CommitVersion(3)).value().as_deref(),
		Some(b"v3".as_slice()),
		"v3 (> W) stays in the commit tier"
	);

	assert_eq!(get(&store, &k, 3).as_deref(), Some(b"v3".as_slice()));
	assert_eq!(get(&store, &k, 2).as_deref(), Some(b"v2".as_slice()), "served from persistent after eviction");
	let scanned = scan_keys(&store, 3);
	assert!(
		scanned.iter().any(|(kk, vv)| kk == k.encode().as_ref() && vv == b"v3"),
		"scan must still see the live row"
	);
}

#[test]
fn persistent_false_object_keeps_its_live_row_without_persisting() {
	// A persistent:false row has no other copy and must live until its required row ttl removes it, never be
	// persisted.
	let (store, _guard) = store_with_persistent();
	let kind = EntryKind::Source(STORAGE, EntryLayout::Row);
	let k = row_key(1);

	commit(&store, &k, 1, "v1");
	commit(&store, &k, 2, "v2");

	sweep_through_store(&store, CommitVersion(2), false);

	let commit_tier = store.commit();
	assert_eq!(
		commit_tier.get(kind, k.encode().as_ref(), CommitVersion(2)).value().as_deref(),
		Some(b"v2".as_slice()),
		"the live persistent:false row must stay in the commit tier below W"
	);
	assert!(
		matches!(commit_tier.get(kind, k.encode().as_ref(), CommitVersion(1)), VersionedGetResult::NotFound),
		"the version v2 replaced is dead and must be dropped"
	);

	let persistent = store.persistent().unwrap();
	assert!(
		matches!(
			persistent
				.get(&system_ctx(), kind, std::slice::from_ref(&k.encode().as_ref()), CommitVersion(2))
				.unwrap()
				.remove(0),
			VersionedGetResult::NotFound
		),
		"a persistent:false object must NOT be written to the persistent tier"
	);

	assert_eq!(get(&store, &k, 2), Some(b"v2".to_vec()), "the live persistent:false row must stay readable");
}

#[test]
fn mvcc_view_after_eviction_matches_a_never_evicted_store() {
	// The tier boundary eviction introduces must be invisible to MVCC semantics at and above W.
	let (evicted, _evicted_guard) = store_with_persistent();
	let (intact, _intact_guard) = store_with_persistent();
	let k = row_key(1);

	for store in [&evicted, &intact] {
		commit(store, &k, 1, "v1");
		commit(store, &k, 2, "v2");
		commit(store, &k, 3, "v3");
	}

	sweep_through_store(&evicted, CommitVersion(2), true);

	// Only the latest-<=W value survives, so parity holds at and above W; snapshot 1 is unreachable by
	// design - that is the RAM-bounding trade.
	for snapshot in [2u64, 3, 4] {
		assert_eq!(
			get(&evicted, &k, snapshot),
			get(&intact, &k, snapshot),
			"snapshot {snapshot} (>= W) must resolve identically in the evicted and intact stores"
		);
	}

	// Spell out the absolute expectations so the parity check cannot pass vacuously (both stores broken alike).
	assert_eq!(get(&evicted, &k, 3).as_deref(), Some(b"v3".as_slice()), "v3 from the commit tier");
	assert_eq!(get(&evicted, &k, 2).as_deref(), Some(b"v2".as_slice()), "v2 from the persistent tier");
	assert_eq!(
		get(&intact, &k, 1).as_deref(),
		Some(b"v1".as_slice()),
		"the never-evicted store still holds v1 in its commit-tier history"
	);
	assert_eq!(
		get(&evicted, &k, 1),
		None,
		"v1 (below W) was discarded by the sweep: only the latest-<=W value is preserved"
	);
}

#[test]
fn versions_above_w_are_left_entirely_resident() {
	// With W below every committed version, an over-eager sweep would surface here.
	let (store, _guard) = store_with_persistent();
	let kind = EntryKind::Source(STORAGE, EntryLayout::Row);
	let k = row_key(1);
	commit(&store, &k, 5, "v5");

	sweep_through_store(&store, CommitVersion(3), true);

	let commit_tier = store.commit();
	assert_eq!(
		commit_tier.get(kind, k.encode().as_ref(), CommitVersion(5)).value().as_deref(),
		Some(b"v5".as_slice()),
		"v5 (> W) must stay resident"
	);
	let persistent = store.persistent().unwrap();
	assert!(
		matches!(
			persistent
				.get(&system_ctx(), kind, std::slice::from_ref(&k.encode().as_ref()), CommitVersion(5))
				.unwrap()
				.remove(0),
			VersionedGetResult::NotFound
		),
		"nothing below W => nothing persisted"
	);
}

struct StaticFlushFloor(CommitVersion);
impl FlushFloor for StaticFlushFloor {
	fn floor(&self) -> CommitVersion {
		self.0
	}
}

struct AllPersistent;
impl ObjectPersistence for AllPersistent {
	fn is_persistent(&self, _storage: StorageId) -> bool {
		true
	}
}

#[test]
fn real_flush_actor_sweep_bounds_ram_end_to_end() {
	// Drives the genuine engine sweep rather than the stand-in. The persistent tier is current-only with a
	// version-guarded upsert, so the sweep must persist the latest-<=W value (v2); anything writing the
	// current v3 out-of-band makes a read at the W snapshot return NotFound.
	let (store, _guard) = store_with_fast_flush();
	let kind = EntryKind::Source(STORAGE, EntryLayout::Row);
	let k = row_key(1);

	store.set_row_settings_provider(Arc::new(AllPersistent));
	store.set_flush_floor(Arc::new(StaticFlushFloor(CommitVersion(2))));

	commit(&store, &k, 1, "v1");
	commit(&store, &k, 2, "v2");
	commit(&store, &k, 3, "v3");
	store.flush_pending_blocking();

	let commit_tier = store.commit();
	let deadline = Clock::Real.instant() + Duration::from_seconds(10).unwrap();
	loop {
		let versions = stored_versions(commit_tier, kind, &k, 1..=3);
		let evicted_gone = matches!(
			commit_tier.get(kind, k.encode().as_ref(), CommitVersion(2)),
			VersionedGetResult::NotFound
		);
		if versions == 1 && evicted_gone {
			break;
		}
		if Clock::Real.instant() >= deadline {
			panic!(
				"flush actor sweep did not evict <= W within the timeout (versions={versions}, evicted_gone={evicted_gone})"
			);
		}
		std::thread::yield_now();
	}

	assert_eq!(
		commit_tier.get(kind, k.encode().as_ref(), CommitVersion(3)).value().as_deref(),
		Some(b"v3".as_slice()),
		"v3 (> W) stays resident in the commit tier after the sweep"
	);
	assert_eq!(get(&store, &k, 3).as_deref(), Some(b"v3".as_slice()), "the live snapshot reads correctly");

	let persistent = store.persistent().unwrap();
	assert_eq!(
		persistent
			.get(&system_ctx(), kind, std::slice::from_ref(&k.encode().as_ref()), CommitVersion(2))
			.unwrap()
			.remove(0)
			.value()
			.as_deref(),
		Some(b"v2".as_slice()),
		"the latest-<=W value (v2) is durable in the persistent tier"
	);

	assert_eq!(
		get(&store, &k, 2).as_deref(),
		Some(b"v2".as_slice()),
		"a read at the flush floor must resolve to the latest-<=W value from persistent, not NotFound"
	);
}

#[test]
fn real_flush_actor_seeds_read_tier_on_eviction() {
	// Removing the persistent row after eviction isolates the read tier as the only possible source, so a
	// successful read proves the sweep seeded rather than invalidated.
	let (store, _guard) = store_with_fast_flush();
	let kind = EntryKind::Source(STORAGE, EntryLayout::Row);
	let k = row_key(1);

	store.set_row_settings_provider(Arc::new(AllPersistent));
	store.set_flush_floor(Arc::new(StaticFlushFloor(CommitVersion(2))));

	commit(&store, &k, 1, "v1");
	commit(&store, &k, 2, "v2");
	store.flush_pending_blocking();

	let commit_tier = store.commit();
	let deadline = Clock::Real.instant() + Duration::from_seconds(10).unwrap();
	loop {
		let evicted = matches!(
			commit_tier.get(kind, k.encode().as_ref(), CommitVersion(2)),
			VersionedGetResult::NotFound
		);
		if evicted {
			break;
		}
		if Clock::Real.instant() >= deadline {
			panic!("flush actor sweep did not evict v2 from the commit tier within the timeout");
		}
		std::thread::yield_now();
	}

	let persistent = store.persistent().unwrap();
	assert_eq!(
		persistent
			.get(&system_ctx(), kind, std::slice::from_ref(&k.encode().as_ref()), CommitVersion(2))
			.unwrap()
			.remove(0)
			.value()
			.as_deref(),
		Some(b"v2".as_slice()),
		"the evicted key must have been durable in the persistent tier before the removal"
	);
	persistent.set(CommitVersion(3), HashMap::from([(kind, vec![(k.encode(), None)])])).unwrap();

	assert_eq!(
		get(&store, &k, 2).as_deref(),
		Some(b"v2".as_slice()),
		"after eviction the read tier must serve the seeded value even though the persistent row is gone; \
		 invalidate-on-evict would return NotFound here"
	);
}

#[test]
fn seeded_read_tier_entry_loses_to_a_newer_resident_commit_version() {
	// A seeded (older) read-tier entry must never shadow a newer version still resident in the commit tier;
	// removing the persistent row isolates the seed as the only source of v2.
	let (store, _guard) = store_with_fast_flush();
	let kind = EntryKind::Source(STORAGE, EntryLayout::Row);
	let k = row_key(1);

	store.set_row_settings_provider(Arc::new(AllPersistent));
	store.set_flush_floor(Arc::new(StaticFlushFloor(CommitVersion(2))));

	commit(&store, &k, 1, "v1");
	commit(&store, &k, 2, "v2");
	commit(&store, &k, 5, "v5");
	store.flush_pending_blocking();

	let commit_tier = store.commit();
	let deadline = Clock::Real.instant() + Duration::from_seconds(10).unwrap();
	loop {
		let evicted = matches!(
			commit_tier.get(kind, k.encode().as_ref(), CommitVersion(2)),
			VersionedGetResult::NotFound
		);
		if evicted {
			break;
		}
		if Clock::Real.instant() >= deadline {
			panic!("flush actor sweep did not evict <= W (v2) from the commit tier within the timeout");
		}
		std::thread::yield_now();
	}

	let persistent = store.persistent().unwrap();
	persistent.set(CommitVersion(3), HashMap::from([(kind, vec![(k.encode(), None)])])).unwrap();

	assert_eq!(get(&store, &k, 5).as_deref(), Some(b"v5".as_slice()), "a reader at v5 must see the resident v5");
	assert_eq!(
		get(&store, &k, 2).as_deref(),
		Some(b"v2".as_slice()),
		"an older snapshot must be served the seeded v2 from the read tier"
	);
	assert_eq!(get(&store, &k, 4).as_deref(), Some(b"v2".as_slice()), "v4 resolves to the latest <= 4 (seeded v2)");
}

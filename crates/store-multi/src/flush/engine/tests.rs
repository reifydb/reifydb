// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::hash_map::DefaultHasher,
	hash::{Hash, Hasher},
	panic::{AssertUnwindSafe, catch_unwind},
	slice::from_ref,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use reifydb_core::{
	event::EventListener,
	interface::{
		catalog::{id::object::TableId, storage::StorageId},
		store::{EntryLayout, storage_key},
	},
	key::row::RowKey,
};
use reifydb_runtime::{
	actor::system::ActorSystem,
	context::{RuntimeContext, transaction::TransactionContext},
	shutdown::Shutdown,
};
use reifydb_sqlite::{DbPath, SqliteConfig, SqliteTempPathGuard};
use reifydb_store_commit::VersionedGetResult;
use reifydb_value::{util::cowvec::CowVec, value::row_number::RowNumber};
use rusqlite::Connection;

use super::*;
use crate::tier::{TierStorage, point::MultiPointConfig};

const FIRST_VERSION: u64 = 1;
const HOT_KINDS: u64 = 3;
const COLD_FIRST_VERSION: u64 = 50;
const DEEP_KEYS: u64 = 400;
const SLICES: u64 = 20;
const COLD_VERSION: u64 = 50;
const OLD_VERSION: u64 = 1;
const YOUNG_VERSION: u64 = 100;

const KINDS_PREFIX: u64 = 40;
const KEYS_PER_ROUND_PREFIX: u64 = 20;
const KEYS_PER_SLICE_PREFIX: u64 = 40;
const ROUNDS_PREFIX: u64 = 60;
const KEYS_PER_ROUND_BACKLOG: u64 = 40;
const KEYS_PER_SLICE_BACKLOG: u64 = 30;
const ROUNDS_BACKLOG: u64 = 80;
const KEYS_PER_SLICE_RESUME: u64 = 10;
const KINDS_OLDEST: u64 = 6;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn ek(s: &str) -> EncodedKey {
	let mut hasher = DefaultHasher::new();
	s.hash(&mut hasher);
	RowKey::encoded(StorageId::table(TableId(1)), RowNumber(hasher.finish()))
}

fn val(s: &str) -> CowVec<u8> {
	CowVec::new(s.as_bytes().to_vec())
}

fn write(buffer: &CommitStore, kind: EntryKind, key: &EncodedKey, version: u64, value: &str) {
	buffer.set(CommitVersion(version), HashMap::from([(kind, vec![(key.clone(), Some(val(value)))])]));
}

fn budget_for(keys: &[String], value: &str) -> ByteSize {
	let storage = CommitStore::new();
	for key in keys {
		storage.set(CommitVersion(1), HashMap::from([(EntryKind::Multi, vec![(ek(key), Some(val(value)))])]));
	}
	let (_, _, consumed, _) = storage.collect_evictable_below(
		EntryKind::Multi,
		CommitVersion(1),
		ByteSize::from_bytes(u64::MAX),
		None,
	);
	consumed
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

struct NonePersistent;

impl ObjectPersistence for NonePersistent {
	fn is_persistent(&self, _storage: StorageId) -> bool {
		false
	}
}

fn build_engine(
	persistence: Arc<dyn ObjectPersistence>,
	flush_floor: Option<CommitVersion>,
) -> (FlushEngine, SqliteTempPathGuard) {
	let buffer = CommitStore::new();
	let (persistent, guard) = MultiPersistentTier::sqlite_in_memory();
	let persistence_lock: Arc<OnceLock<Arc<dyn ObjectPersistence>>> = Arc::new(OnceLock::new());
	let _ = persistence_lock.set(persistence);
	let flush_floor_lock: Arc<RwLock<Option<Arc<dyn FlushFloor>>>> = Arc::new(RwLock::new(None));
	if let Some(w) = flush_floor {
		*flush_floor_lock.write() = Some(Arc::new(StaticFlushFloor(w)));
	}
	(
		FlushEngine::new(
			buffer,
			persistent,
			persistence_lock,
			no_wal_checkpoint(),
			flush_floor_lock,
			Clock::Real,
			testing_event_bus(),
		),
		guard,
	)
}

fn build_engine_over(persistent: MultiPersistentTier, flush_floor: Option<CommitVersion>) -> FlushEngine {
	let buffer = CommitStore::new();
	let persistence_lock: Arc<OnceLock<Arc<dyn ObjectPersistence>>> = Arc::new(OnceLock::new());
	let _ = persistence_lock.set(Arc::new(AllPersistent));
	let flush_floor_lock: Arc<RwLock<Option<Arc<dyn FlushFloor>>>> = Arc::new(RwLock::new(None));
	if let Some(w) = flush_floor {
		*flush_floor_lock.write() = Some(Arc::new(StaticFlushFloor(w)));
	}
	FlushEngine::new(
		buffer,
		persistent,
		persistence_lock,
		no_wal_checkpoint(),
		flush_floor_lock,
		Clock::Real,
		testing_event_bus(),
	)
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

struct DurableThrough {
	version: CommitVersion,
	saved: Mutex<Option<CommitVersion>>,
}

impl WalCheckpoint for DurableThrough {
	fn make_durable(&self) -> Result<CommitVersion, ValueError> {
		Ok(self.version)
	}

	fn saved_through(&self, version: CommitVersion) -> Result<(), ValueError> {
		*self.saved.lock() = Some(version);
		Ok(())
	}
}

fn no_wal_checkpoint() -> Arc<OnceLock<Arc<dyn WalCheckpoint>>> {
	let lock: Arc<OnceLock<Arc<dyn WalCheckpoint>>> = Arc::new(OnceLock::new());
	let _ = lock.set(Arc::new(NoWalCheckpoint));
	lock
}

fn testing_event_bus() -> EventBus {
	EventBus::new(&ActorSystem::testing(Clock::testing()).spawner())
}

#[derive(Clone, Default)]
struct SweepCollector {
	events: Arc<Mutex<Vec<MultiSweptEvent>>>,
}

impl EventListener<MultiSweptEvent> for SweepCollector {
	fn on(&self, event: &MultiSweptEvent) {
		self.events.lock().push(event.clone());
	}
}

fn build_engine_watching_sweeps(
	persistence: Arc<dyn ObjectPersistence>,
	flush_floor: CommitVersion,
) -> (FlushEngine, SqliteTempPathGuard, SweepCollector) {
	let buffer = CommitStore::new();
	let (persistent, guard) = MultiPersistentTier::sqlite_in_memory();
	let persistence_lock: Arc<OnceLock<Arc<dyn ObjectPersistence>>> = Arc::new(OnceLock::new());
	let _ = persistence_lock.set(persistence);
	let flush_floor_lock: Arc<RwLock<Option<Arc<dyn FlushFloor>>>> = Arc::new(RwLock::new(None));
	*flush_floor_lock.write() = Some(Arc::new(StaticFlushFloor(flush_floor)));

	let event_bus = testing_event_bus();
	let collector = SweepCollector::default();
	event_bus.register::<MultiSweptEvent, _>(collector.clone());

	(
		FlushEngine::new(
			buffer,
			persistent,
			persistence_lock,
			no_wal_checkpoint(),
			flush_floor_lock,
			Clock::Real,
			event_bus,
		),
		guard,
		collector,
	)
}

#[test]
fn a_sweep_reports_every_version_it_evicted_from_the_commit_buffer() {
	let (engine, _guard, collector) = build_engine_watching_sweeps(Arc::new(AllPersistent), CommitVersion(2));
	let kind = EntryKind::Source(StorageId::table(TableId(1)), EntryLayout::Row);
	let key = ek("k");

	write(&engine.commit, kind, &key, 1, "v1");
	write(&engine.commit, kind, &key, 2, "v2");

	engine.sweep(CommitVersion(2));
	engine.event_bus.wait_for_completion();

	let events = collector.events.lock().clone();
	assert_eq!(events.len(), 1, "one sweep slice must report exactly once");

	let evictions = events[0].evictions();
	assert_eq!(evictions.len(), 2, "both versions left the buffer and both must be accounted");

	let current: Vec<&MultiEviction> = evictions.iter().filter(|e| e.current).collect();
	assert_eq!(current.len(), 1, "exactly one of the two was the live version");
	assert_eq!(
		current[0].value_bytes,
		ByteSize::from_bytes(2),
		"the evicted bytes must be the value's own, not a placeholder"
	);

	let superseded: Vec<&MultiEviction> = evictions.iter().filter(|e| !e.current).collect();
	assert_eq!(superseded.len(), 1, "v1 was superseded by v2 and is discarded, not persisted");

	let persists = events[0].persists();
	assert_eq!(persists.len(), 1, "only the latest version below the cutoff reaches the persistent tier");
	assert_eq!(persists[0].value_bytes, ByteSize::from_bytes(2));
}

#[test]
fn a_sweep_that_persists_nothing_still_reports_what_it_discarded() {
	let (engine, _guard, collector) = build_engine_watching_sweeps(Arc::new(NonePersistent), CommitVersion(2));
	let kind = EntryKind::Source(StorageId::table(TableId(1)), EntryLayout::Row);
	let key = ek("k");

	write(&engine.commit, kind, &key, 1, "v1");
	write(&engine.commit, kind, &key, 2, "v2");

	engine.sweep(CommitVersion(2));
	engine.event_bus.wait_for_completion();

	let events = collector.events.lock().clone();
	assert_eq!(events.len(), 1);
	assert_eq!(events[0].evictions().len(), 2, "the discarded versions are still reported");
	assert!(events[0].persists().is_empty(), "a non-persistent object persists nothing");
}

fn build_engine_with_point(
	persistence: Arc<dyn ObjectPersistence>,
	flush_floor: CommitVersion,
	point: MultiPointTier,
) -> (FlushEngine, SqliteTempPathGuard) {
	let buffer = CommitStore::new();
	let (persistent, guard) = MultiPersistentTier::sqlite_in_memory();
	let persistence_lock: Arc<OnceLock<Arc<dyn ObjectPersistence>>> = Arc::new(OnceLock::new());
	let _ = persistence_lock.set(persistence);
	let flush_floor_lock: Arc<RwLock<Option<Arc<dyn FlushFloor>>>> = Arc::new(RwLock::new(None));
	*flush_floor_lock.write() = Some(Arc::new(StaticFlushFloor(flush_floor)));
	(
		FlushEngine::new(
			buffer,
			persistent,
			persistence_lock,
			no_wal_checkpoint(),
			flush_floor_lock,
			Clock::Real,
			testing_event_bus(),
		)
		.with_point(Some(point)),
		guard,
	)
}

#[test]
fn eviction_cutoff_is_none_without_flush_floor() {
	let (actor, _guard) = build_engine(Arc::new(AllPersistent), None);
	assert!(actor.eviction_cutoff().is_none(), "no flush floor set => no eviction");
}

#[test]
fn eviction_cutoff_is_none_at_zero() {
	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(0)));
	assert!(actor.eviction_cutoff().is_none());
}

#[test]
fn a_pinned_cutoff_reports_the_entries_it_could_not_release() {
	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(1)));
	let kind = EntryKind::Source(StorageId::Table(TableId(1)), EntryLayout::Row);
	for i in 0..8u64 {
		write(&actor.commit, kind, &ek(&format!("k{i}")), 10 + i, "v");
	}

	let outcome = actor.sweep_slice(FLUSH_BYTE_BUDGET);

	assert_eq!(outcome.reclaimed, 0, "nothing is below the pinned cutoff, so nothing can be reclaimed");
	assert_eq!(
		outcome.backlog, 8,
		"the entries the cutoff could not release must still be reported, or a pinned flush floor \
		 looks exactly like an idle one"
	);
	assert!(
		outcome.progress.is_exhausted(),
		"budget exhaustion must not be the backlog signal: a pinned cutoff collects nothing and \
		 therefore never reports more work to do"
	);
}

#[test]
fn a_cutoff_that_can_release_reports_what_it_reclaimed() {
	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(20)));
	let kind = EntryKind::Source(StorageId::Table(TableId(1)), EntryLayout::Row);
	for i in 0..8u64 {
		write(&actor.commit, kind, &ek(&format!("k{i}")), 10 + i, "v");
	}

	let outcome = actor.sweep_slice(FLUSH_BYTE_BUDGET);

	assert!(outcome.reclaimed > 0, "entries below the cutoff must count as work done");
	assert_eq!(outcome.backlog, 0, "a drained buffer reports no backlog");
}

#[test]
fn sweep_persists_then_evicts_persistent_object_below_flush_floor() {
	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(2)));
	let kind = EntryKind::Source(StorageId::Table(TableId(1)), EntryLayout::Row);
	let key = ek("k");
	write(&actor.commit, kind, &key, 1, "v1");
	write(&actor.commit, kind, &key, 2, "v2");
	write(&actor.commit, kind, &key, 3, "v3");

	actor.sweep(CommitVersion(2));

	assert!(
		matches!(actor.commit.get(kind, key.as_ref(), CommitVersion(2)), VersionedGetResult::NotFound),
		"v2 must be gone from the buffer after eviction"
	);
	assert!(
		matches!(
			actor.persistent
				.get(&system_ctx(), kind, from_ref(&key.as_ref()), CommitVersion(2))
				.unwrap()
				.remove(0),
			VersionedGetResult::Value { .. }
		),
		"v2 must survive in the persistent tier"
	);

	assert_eq!(
		actor.commit.get(kind, key.as_ref(), CommitVersion(3)).value().as_deref(),
		Some(b"v3".as_slice()),
		"v3 (> cutoff) must stay in the buffer"
	);
}

#[test]
fn sweep_evicts_non_persistent_object_without_persisting() {
	let (actor, _guard) = build_engine(Arc::new(NonePersistent), Some(CommitVersion(2)));
	let kind = EntryKind::Source(StorageId::Table(TableId(7)), EntryLayout::Row);
	let key = ek("ephemeral");
	write(&actor.commit, kind, &key, 1, "v1");
	write(&actor.commit, kind, &key, 2, "v2");
	write(&actor.commit, kind, &key, 3, "v3");

	actor.sweep(CommitVersion(2));

	assert!(
		matches!(actor.commit.get(kind, key.as_ref(), CommitVersion(2)), VersionedGetResult::NotFound),
		"non-persistent object must still be evicted below the flush floor"
	);
	assert!(
		matches!(
			actor.persistent
				.get(&system_ctx(), kind, from_ref(&key.as_ref()), CommitVersion(2))
				.unwrap()
				.remove(0),
			VersionedGetResult::NotFound
		),
		"non-persistent object must NOT be written to the persistent tier"
	);
	assert_eq!(
		actor.commit.get(kind, key.as_ref(), CommitVersion(3)).value().as_deref(),
		Some(b"v3".as_slice()),
		"v3 (> cutoff) must stay resident even for a non-persistent object"
	);
}

#[test]
fn sweep_keeps_everything_when_all_above_flush_floor() {
	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(1)));
	let kind = EntryKind::Source(StorageId::Table(TableId(3)), EntryLayout::Row);
	let key = ek("k");
	write(&actor.commit, kind, &key, 5, "v5");

	actor.sweep(CommitVersion(1));

	assert_eq!(
		actor.commit.get(kind, key.as_ref(), CommitVersion(5)).value().as_deref(),
		Some(b"v5".as_slice()),
		"a version above the flush floor must never be evicted"
	);
	assert!(
		matches!(
			actor.persistent
				.get(&system_ctx(), kind, from_ref(&key.as_ref()), CommitVersion(5))
				.unwrap()
				.remove(0),
			VersionedGetResult::NotFound
		),
		"nothing below the flush floor => nothing persisted"
	);
}

#[test]
fn sweep_seeds_evicted_keys_into_the_read_tier() {
	let point = MultiPointTier::new(MultiPointConfig::testing()).unwrap();
	let (actor, _guard) = build_engine_with_point(Arc::new(AllPersistent), CommitVersion(2), point.clone());
	let kind = EntryKind::Source(StorageId::Table(TableId(11)), EntryLayout::Row);
	let key = ek("k");
	write(&actor.commit, kind, &key, 1, "v1");
	write(&actor.commit, kind, &key, 2, "v2");

	point.insert(kind, vec![(key.clone(), CommitVersion(2), Some(val("stale")))]);

	actor.sweep(CommitVersion(2));

	match point.get(kind, storage_key(&key).1, &key, CommitVersion(2)) {
		VersionedGetResult::Value {
			value,
			..
		} => assert_eq!(
			value.as_ref(),
			val("v2").as_ref(),
			"the point tier must hold the persisted value, not the stale one"
		),
		other => panic!("the sweep must seed the evicted key into the point tier, got {other:?}"),
	}
}

#[test]
fn sweep_seeds_a_delete_of_a_persisted_row_into_the_read_tier() {
	let point = MultiPointTier::new(MultiPointConfig::testing()).unwrap();
	let (actor, _guard) = build_engine_with_point(Arc::new(AllPersistent), CommitVersion(2), point.clone());
	let kind = EntryKind::Source(StorageId::Table(TableId(21)), EntryLayout::Row);
	let key = ek("k");
	actor.persistent.set(CommitVersion(1), HashMap::from([(kind, vec![(key.clone(), Some(val("v1")))])])).unwrap();
	point.insert(kind, vec![(key.clone(), CommitVersion(1), Some(val("v1")))]);
	write(&actor.commit, kind, &key, 1, "v1");
	actor.commit.set(CommitVersion(2), HashMap::from([(kind, vec![(key.clone(), None)])]));

	actor.sweep(CommitVersion(2));

	assert!(
		matches!(point.get(kind, storage_key(&key).1, &key, CommitVersion(2)), VersionedGetResult::Tombstone),
		"an evicted delete that matched a persisted row must be seeded into the point tier as a \
		 definitive miss, never left holding the value it deleted"
	);
}

#[test]
fn sweep_invalidates_rejected_key_but_seeds_accepted() {
	let point = MultiPointTier::new(MultiPointConfig::testing()).unwrap();
	let (actor, _guard) = build_engine_with_point(Arc::new(AllPersistent), CommitVersion(2), point.clone());
	let kind = EntryKind::Source(StorageId::Table(TableId(22)), EntryLayout::Row);
	let rejected = ek("rejected");
	let accepted = ek("accepted");

	actor.persistent
		.set(CommitVersion(3), HashMap::from([(kind, vec![(rejected.clone(), Some(val("high")))])]))
		.unwrap();

	point.insert(kind, vec![(rejected.clone(), CommitVersion(2), Some(val("stale")))]);

	write(&actor.commit, kind, &rejected, 2, "low");
	write(&actor.commit, kind, &accepted, 2, "b");

	actor.sweep(CommitVersion(2));

	assert!(
		matches!(
			point.get(kind, storage_key(&rejected).1, &rejected, CommitVersion(2)),
			VersionedGetResult::NotFound
		),
		"a guard-rejected key must be invalidated in the point tier so reads fall through to the newer \
		 persisted value, never serving the stale entry"
	);
	match point.get(kind, storage_key(&accepted).1, &accepted, CommitVersion(2)) {
		VersionedGetResult::Value {
			value,
			..
		} => assert_eq!(value.as_ref(), val("b").as_ref(), "the accepted key must be seeded"),
		other => panic!("the accepted key must be seeded into the point tier, got {other:?}"),
	}
}

#[test]
fn sweep_seed_respects_read_tier_downgrade_guard() {
	let point = MultiPointTier::new(MultiPointConfig::testing()).unwrap();
	let (actor, _guard) = build_engine_with_point(Arc::new(AllPersistent), CommitVersion(2), point.clone());
	let kind = EntryKind::Source(StorageId::Table(TableId(23)), EntryLayout::Row);
	let key = ek("k");

	point.insert(kind, vec![(key.clone(), CommitVersion(5), Some(val("newer")))]);

	write(&actor.commit, kind, &key, 2, "older");
	actor.sweep(CommitVersion(2));

	match point.get(kind, storage_key(&key).1, &key, CommitVersion(5)) {
		VersionedGetResult::Value {
			value,
			..
		} => assert_eq!(
			value.as_ref(),
			val("newer").as_ref(),
			"the older seeded value must not overwrite a newer resident point-tier entry"
		),
		other => panic!("the newer point-tier entry must survive the sweep's seed, got {other:?}"),
	}
}

#[test]
fn sweep_invalidates_ephemeral_object_in_read_tier() {
	let point = MultiPointTier::new(MultiPointConfig::testing()).unwrap();
	let (actor, _guard) = build_engine_with_point(Arc::new(NonePersistent), CommitVersion(2), point.clone());
	let kind = EntryKind::Source(StorageId::Table(TableId(24)), EntryLayout::Row);
	let key = ek("k");

	point.insert(kind, vec![(key.clone(), CommitVersion(2), Some(val("stale")))]);
	write(&actor.commit, kind, &key, 2, "v2");

	actor.sweep(CommitVersion(2));

	assert!(
		matches!(point.get(kind, storage_key(&key).1, &key, CommitVersion(2)), VersionedGetResult::NotFound),
		"an ephemeral (persistent:false) object must be invalidated in the point tier, never seeded"
	);
	assert!(
		matches!(
			actor.persistent
				.get(&system_ctx(), kind, from_ref(&key.as_ref()), CommitVersion(2))
				.unwrap()
				.remove(0),
			VersionedGetResult::NotFound
		),
		"an ephemeral object must not be persisted"
	);
}

#[test]
fn sweep_seeds_accepted_keys_across_version_buckets() {
	let point = MultiPointTier::new(MultiPointConfig::testing()).unwrap();
	let (actor, _guard) = build_engine_with_point(Arc::new(AllPersistent), CommitVersion(4), point.clone());
	let kind = EntryKind::Source(StorageId::Table(TableId(25)), EntryLayout::Row);
	let a = ek("a");
	let b = ek("b");
	write(&actor.commit, kind, &a, 1, "a1");
	write(&actor.commit, kind, &a, 2, "a2");
	write(&actor.commit, kind, &b, 3, "b3");
	write(&actor.commit, kind, &b, 4, "b4");

	actor.sweep(CommitVersion(4));

	match point.get(kind, storage_key(&a).1, &a, CommitVersion(4)) {
		VersionedGetResult::Value {
			value,
			..
		} => assert_eq!(value.as_ref(), val("a2").as_ref(), "a's latest-<=W (v2) must be seeded"),
		other => panic!("key a must be seeded across version buckets, got {other:?}"),
	}
	match point.get(kind, storage_key(&b).1, &b, CommitVersion(4)) {
		VersionedGetResult::Value {
			value,
			..
		} => assert_eq!(value.as_ref(), val("b4").as_ref(), "b's latest-<=W (v4) must be seeded"),
		other => panic!("key b must be seeded across version buckets, got {other:?}"),
	}
}

#[test]
fn sweep_removes_the_persisted_row_so_deleted_keys_stay_deleted_after_eviction() {
	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(2)));
	let kind = EntryKind::Source(StorageId::Table(TableId(12)), EntryLayout::Row);
	let key = ek("k");
	actor.persistent.set(CommitVersion(1), HashMap::from([(kind, vec![(key.clone(), Some(val("v1")))])])).unwrap();
	write(&actor.commit, kind, &key, 1, "v1");
	actor.commit.set(CommitVersion(2), HashMap::from([(kind, vec![(key.clone(), None)])]));

	actor.sweep(CommitVersion(2));

	assert!(
		matches!(actor.commit.get(kind, key.as_ref(), CommitVersion(2)), VersionedGetResult::NotFound),
		"both versions are gone from the buffer"
	);
	assert!(
		matches!(
			actor.persistent
				.get(&system_ctx(), kind, from_ref(&key.as_ref()), CommitVersion(2))
				.unwrap()
				.remove(0),
			VersionedGetResult::NotFound
		),
		"the persisted row must be gone - leaving it behind resurrects v1 once the buffer drops it"
	);
}

#[test]
fn sweep_evicts_below_and_keeps_above_across_multiple_keys() {
	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(2)));
	let kind = EntryKind::Source(StorageId::Table(TableId(13)), EntryLayout::Row);
	let cold = ek("cold");
	let hot = ek("hot");
	write(&actor.commit, kind, &cold, 1, "cold1");
	write(&actor.commit, kind, &hot, 4, "hot4");

	actor.sweep(CommitVersion(2));

	assert!(
		matches!(actor.commit.get(kind, cold.as_ref(), CommitVersion(2)), VersionedGetResult::NotFound),
		"cold (v1 <= cutoff) must be evicted from the buffer"
	);
	assert!(
		matches!(
			actor.persistent
				.get(&system_ctx(), kind, from_ref(&cold.as_ref()), CommitVersion(2))
				.unwrap()
				.remove(0),
			VersionedGetResult::Value { .. }
		),
		"cold must survive in persistent"
	);
	assert_eq!(
		actor.commit.get(kind, hot.as_ref(), CommitVersion(4)).value().as_deref(),
		Some(b"hot4".as_slice()),
		"hot (v4 > cutoff) must stay resident in the buffer"
	);
	assert!(
		matches!(
			actor.persistent
				.get(&system_ctx(), kind, from_ref(&hot.as_ref()), CommitVersion(4))
				.unwrap()
				.remove(0),
			VersionedGetResult::NotFound
		),
		"hot must not be persisted - it is above the flush floor"
	);
}

#[test]
fn flush_all_persists_every_key_regardless_of_flush_floor() {
	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(1)));
	let kind = EntryKind::Source(StorageId::Table(TableId(101)), EntryLayout::Row);
	let cold = ek("cold");
	let hot = ek("hot");
	write(&actor.commit, kind, &cold, 2, "cold2");
	write(&actor.commit, kind, &hot, 50, "hot50");

	actor.sweep(CommitVersion(u64::MAX));

	assert_eq!(
		actor.persistent
			.get(&system_ctx(), kind, from_ref(&cold.as_ref()), CommitVersion(u64::MAX))
			.unwrap()
			.remove(0)
			.value()
			.as_deref(),
		Some(b"cold2".as_slice()),
		"a key committed above the flush floor must be persisted by a full flush"
	);
	assert_eq!(
		actor.persistent
			.get(&system_ctx(), kind, from_ref(&hot.as_ref()), CommitVersion(u64::MAX))
			.unwrap()
			.remove(0)
			.value()
			.as_deref(),
		Some(b"hot50".as_slice()),
		"the latest committed value of every key must survive a full flush"
	);
	assert!(
		matches!(actor.commit.get(kind, hot.as_ref(), CommitVersion(u64::MAX)), VersionedGetResult::NotFound),
		"a full flush drains the buffer after persisting"
	);
}

#[test]
fn a_sweep_saves_nothing_past_what_the_log_made_durable() {
	let (persistent, _guard) = MultiPersistentTier::sqlite_in_memory();
	let persistence_lock: Arc<OnceLock<Arc<dyn ObjectPersistence>>> = Arc::new(OnceLock::new());
	let _ = persistence_lock.set(Arc::new(AllPersistent));
	let checkpoint = Arc::new(DurableThrough {
		version: CommitVersion(100),
		saved: Mutex::new(None),
	});
	let checkpoint_lock: Arc<OnceLock<Arc<dyn WalCheckpoint>>> = Arc::new(OnceLock::new());
	let _ = checkpoint_lock.set(checkpoint.clone());
	let engine = FlushEngine::new(
		CommitStore::new(),
		persistent,
		persistence_lock,
		checkpoint_lock,
		Arc::new(RwLock::new(None)),
		Clock::Real,
		testing_event_bus(),
	);
	let kind = EntryKind::Source(StorageId::Table(TableId(34)), EntryLayout::Row);
	let durable = ek("durable");
	let ahead = ek("ahead");
	write(&engine.commit, kind, &durable, 100, "durable");
	write(&engine.commit, kind, &ahead, 101, "ahead");

	engine.sweep(CommitVersion(200));

	assert_eq!(
		engine.persistent
			.get(&system_ctx(), kind, from_ref(&durable.as_ref()), CommitVersion(u64::MAX))
			.unwrap()
			.remove(0)
			.value()
			.as_deref(),
		Some(b"durable".as_slice()),
		"a row the log has made durable must reach the store"
	);
	assert!(
		!matches!(
			engine.persistent
				.get(&system_ctx(), kind, from_ref(&ahead.as_ref()), CommitVersion(u64::MAX))
				.unwrap()
				.remove(0),
			VersionedGetResult::Value { .. }
		),
		"a row above the durable mark must not reach the store"
	);
	assert_eq!(engine.persistent.saved_through().unwrap(), CommitVersion(100));
	assert_eq!(*checkpoint.saved.lock(), Some(CommitVersion(100)), "the log floor must not pass the durable mark");
}

#[test]
fn sweep_aborts_and_keeps_buffer_when_persist_fails() {
	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(2)));
	let row_kind = EntryKind::Source(StorageId::Table(TableId(31)), EntryLayout::Row);
	let dict_kind = EntryKind::Multi;
	let row_key = ek("row-referencing-id-7");
	let dict_key = ek("dictionary-entry-7");
	write(&actor.commit, row_kind, &row_key, 1, "id=7");
	write(&actor.commit, dict_kind, &dict_key, 1, "entry-7");

	actor.persistent.shutdown().unwrap();
	actor.sweep(CommitVersion(2));

	assert_eq!(
		actor.commit.get(row_kind, row_key.as_ref(), CommitVersion(2)).value().as_deref(),
		Some(b"id=7".as_slice()),
		"a failed persist must leave the row write in the commit buffer, not drop the only copy"
	);
	assert_eq!(
		actor.commit.get(dict_kind, dict_key.as_ref(), CommitVersion(2)).value().as_deref(),
		Some(b"entry-7".as_slice()),
		"a failed persist must leave the dictionary write in the commit buffer, not drop the only copy"
	);
}

#[test]
fn sweep_panics_and_keeps_buffer_when_persist_fails_on_a_live_tier() {
	let (config, _guard) = SqliteConfig::in_memory();
	let DbPath::Memory(path) = config.path.clone() else {
		panic!("in_memory must give a memory path")
	};
	let actor = build_engine_over(MultiPersistentTier::sqlite(config), Some(CommitVersion(2)));
	let kind = EntryKind::Source(StorageId::Table(TableId(34)), EntryLayout::Row);
	let key = ek("row-locked-out");
	write(&actor.commit, kind, &key, 1, "v");

	let blocker = Connection::open(&path).unwrap();
	blocker.execute_batch("BEGIN EXCLUSIVE").unwrap();
	let swept = catch_unwind(AssertUnwindSafe(|| actor.sweep(CommitVersion(2))));

	assert!(swept.is_err(), "a persist failure on a live tier must stop the sweep loudly");
	assert_eq!(
		actor.commit.get(kind, key.as_ref(), CommitVersion(2)).value().as_deref(),
		Some(b"v".as_slice()),
		"a failed persist must leave the write in the commit buffer"
	);
}

#[test]
fn persist_sweep_errors_when_storage_is_shut_down() {
	let (persistent, _guard) = MultiPersistentTier::sqlite_in_memory();
	persistent.shutdown().unwrap();

	let kind = EntryKind::Source(StorageId::Table(TableId(32)), EntryLayout::Row);
	let batches = vec![(CommitVersion(1), HashMap::from([(kind, vec![(ek("k"), Some(val("v")))])]))];
	assert!(
		persistent.persist_sweep(batches, None).is_err(),
		"a shut-down persistent tier must refuse the sweep loudly so the buffer is not dropped"
	);
}

struct MovingFlushFloor(AtomicU64);

impl FlushFloor for MovingFlushFloor {
	fn floor(&self) -> CommitVersion {
		CommitVersion(self.0.load(Ordering::SeqCst))
	}
}

#[test]
fn a_pass_whose_cutoff_falls_mid_way_never_marks_rows_it_did_not_write_as_saved() {
	let (persistent, _guard) = MultiPersistentTier::sqlite_in_memory();
	let moving = Arc::new(MovingFlushFloor(AtomicU64::new(5)));
	let persistence_lock: Arc<OnceLock<Arc<dyn ObjectPersistence>>> = Arc::new(OnceLock::new());
	let _ = persistence_lock.set(Arc::new(AllPersistent));
	let flush_floor: Arc<dyn FlushFloor> = moving.clone();
	let engine = FlushEngine::new(
		CommitStore::new(),
		persistent,
		persistence_lock,
		no_wal_checkpoint(),
		Arc::new(RwLock::new(Some(flush_floor))),
		Clock::Real,
		testing_event_bus(),
	);
	let row_kind = EntryKind::Source(StorageId::Table(TableId(33)), EntryLayout::Row);
	let dict_kind = EntryKind::Multi;
	let rows = [(row_kind, "row-a"), (row_kind, "row-b"), (dict_kind, "dict-a"), (dict_kind, "dict-b")];
	for (kind, key) in rows {
		write(&engine.commit, kind, &ek(key), 3, key);
	}

	engine.sweep_slice(ByteSize::from_bytes(1));
	assert_eq!(
		engine.persistent.saved_through().unwrap(),
		CommitVersion(0),
		"a one byte slice stops inside the first kind, so the pass must still be open"
	);

	moving.0.store(1, Ordering::SeqCst);
	engine.sweep_slice(ByteSize::from_bytes(u64::MAX));

	let saved = engine.persistent.saved_through().unwrap();
	for (kind, key) in rows {
		let written = matches!(
			engine.persistent
				.get(&system_ctx(), kind, from_ref(&ek(key).as_ref()), CommitVersion(3))
				.unwrap()
				.remove(0),
			VersionedGetResult::Value { .. }
		);
		assert!(
			written || saved < CommitVersion(3),
			"the pass marked saved through {saved:?} while {key} at version 3 never reached sqlite, so a \
			 crash loses it"
		);
	}
}

#[test]
fn sweep_persists_all_kinds_and_versions_together() {
	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(3)));
	let row_kind = EntryKind::Source(StorageId::Table(TableId(33)), EntryLayout::Row);
	let dict_kind = EntryKind::Multi;
	let row_key = ek("row-referencing-id-9");
	let dict_key = ek("dictionary-entry-9");
	write(&actor.commit, row_kind, &row_key, 3, "id=9");
	write(&actor.commit, dict_kind, &dict_key, 2, "entry-9");

	actor.sweep(CommitVersion(3));

	assert_eq!(
		actor.persistent
			.get(&system_ctx(), row_kind, from_ref(&row_key.as_ref()), CommitVersion(3))
			.unwrap()
			.remove(0)
			.value()
			.as_deref(),
		Some(b"id=9".as_slice()),
		"the row write must be durable after the sweep"
	);
	assert_eq!(
		actor.persistent
			.get(&system_ctx(), dict_kind, from_ref(&dict_key.as_ref()), CommitVersion(3))
			.unwrap()
			.remove(0)
			.value()
			.as_deref(),
		Some(b"entry-9".as_slice()),
		"the dictionary write committed at an earlier version must be durable in the same sweep"
	);
	assert!(
		matches!(actor.commit.get(row_kind, row_key.as_ref(), CommitVersion(3)), VersionedGetResult::NotFound),
		"a persisted row write must be drained from the buffer"
	);
	assert!(
		matches!(
			actor.commit.get(dict_kind, dict_key.as_ref(), CommitVersion(3)),
			VersionedGetResult::NotFound
		),
		"a persisted dictionary write must be drained from the buffer"
	);
}

#[test]
fn flush_all_removes_the_persisted_row_for_a_delete_above_the_flush_floor() {
	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(1)));
	let kind = EntryKind::Source(StorageId::Table(TableId(102)), EntryLayout::Row);
	let key = ek("k");
	actor.persistent.set(CommitVersion(5), HashMap::from([(kind, vec![(key.clone(), Some(val("v5")))])])).unwrap();
	write(&actor.commit, kind, &key, 5, "v5");
	actor.commit.set(CommitVersion(9), HashMap::from([(kind, vec![(key.clone(), None)])]));

	actor.sweep(CommitVersion(u64::MAX));

	assert!(
		matches!(
			actor.persistent
				.get(&system_ctx(), kind, from_ref(&key.as_ref()), CommitVersion(u64::MAX))
				.unwrap()
				.remove(0),
			VersionedGetResult::NotFound
		),
		"a delete committed above the flush floor must remove the persisted row, not resurrect v5"
	);
}

#[test]
fn sweep_persists_multi_kind_entries() {
	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(10)));
	let kind = EntryKind::Multi;
	let key = ek("dictionary-entry");
	write(&actor.commit, kind, &key, 5, "mint-id-7");

	actor.sweep(CommitVersion(10));

	assert!(
		matches!(
			actor.persistent
				.get(&system_ctx(), kind, from_ref(&key.as_ref()), CommitVersion(10))
				.unwrap()
				.remove(0),
			VersionedGetResult::Value { .. }
		),
		"a Multi entry committed below the flush floor must reach the persistent tier; \
		 dictionary entries and commit log checkpoints live in this keyspace and are lost on restart if it does not"
	);
}

#[test]
fn a_kind_behind_the_budget_prefix_is_still_swept_under_sustained_writes() {
	let budget = budget_for(&(0..KEYS_PER_SLICE_PREFIX).map(|i| format!("v1-k{i}")).collect::<Vec<_>>(), "x");

	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(1_000_000)));
	let kinds: Vec<EntryKind> = (0..KINDS_PREFIX)
		.map(|i| EntryKind::Source(StorageId::Table(TableId(i + 1)), EntryLayout::Row))
		.collect();

	let chronological_key = |version: u64, key: u64| {
		let sequence = version * KEYS_PER_ROUND_PREFIX + key;
		RowKey::encoded(StorageId::table(TableId(1)), RowNumber(u64::MAX - sequence))
	};

	let round_writes = |version: u64| {
		for kind in &kinds {
			for key in 0..KEYS_PER_ROUND_PREFIX {
				write(&actor.commit, *kind, &chronological_key(version, key), version, "x");
			}
		}
	};

	round_writes(FIRST_VERSION);
	let mut exhausted = 0;
	for round in 0..ROUNDS_PREFIX {
		if actor.sweep_slice(budget).progress.is_yielded() {
			exhausted += 1;
		}
		round_writes(FIRST_VERSION + 1 + round);
	}

	assert_eq!(
		exhausted, ROUNDS_PREFIX,
		"the budget must run out every slice for this to exercise starvation at all"
	);

	assert!(!actor.commit.list_entry_kinds_by_oldest_pending().is_empty(), "writes are still pending");
	let unswept = kinds
		.iter()
		.filter(|kind| {
			(0..KEYS_PER_ROUND_PREFIX).any(|key| {
				!matches!(
					actor.commit.get(
						**kind,
						chronological_key(FIRST_VERSION, key).as_ref(),
						CommitVersion(FIRST_VERSION)
					),
					VersionedGetResult::NotFound
				)
			})
		})
		.count();
	assert!(
		unswept == 0,
		"{unswept} of the {KINDS_PREFIX} kinds still hold a write at version {FIRST_VERSION} after {ROUNDS_PREFIX} \
		 slices, so they were never swept once; that kind pins durable through at the first \
		 write, which clamps the tombstone gc cutoff to zero and leaves every tombstone in the \
		 persistent tier undeletable"
	);
}

#[test]
fn a_kind_that_sorts_behind_a_deeper_backlog_is_still_reached_by_the_sweep() {
	let budget = budget_for(&(0..KEYS_PER_SLICE_BACKLOG).map(|i| format!("v1-k{i}")).collect::<Vec<_>>(), "x");

	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(1_000_000)));
	let hot: Vec<EntryKind> =
		(0..HOT_KINDS).map(|i| EntryKind::Source(StorageId::Table(TableId(i + 1)), EntryLayout::Row)).collect();
	let cold = EntryKind::Source(StorageId::Table(TableId(HOT_KINDS + 1)), EntryLayout::Row);

	for round in 1..=ROUNDS_BACKLOG {
		for kind in &hot {
			for key in 0..KEYS_PER_ROUND_BACKLOG {
				write(&actor.commit, *kind, &ek(&format!("v{round}-k{key}")), round, "x");
			}
		}
		if round == COLD_FIRST_VERSION {
			write(&actor.commit, cold, &ek("cold-key"), round, "x");
		}
		actor.sweep_slice(budget);
	}

	let pending = actor.commit.list_entry_kinds_by_oldest_pending();
	assert!(
		pending.contains(&hot[0]),
		"the hot kinds must stay backlogged, otherwise the budget never ran out and this exercises nothing"
	);
	assert!(
		!pending.contains(&cold),
		"the single write to the cold kind is still pending after {} slices, so the sweep never reached past the hot kinds sorted ahead of it",
		ROUNDS_BACKLOG - COLD_FIRST_VERSION
	);
}

#[test]
fn a_slice_cut_off_mid_kind_resumes_past_it_instead_of_restarting_at_the_head() {
	let budget = budget_for(&(0..KEYS_PER_SLICE_RESUME).map(|i| format!("deep-k{i}")).collect::<Vec<_>>(), "x");

	let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(1_000_000)));
	let deep = EntryKind::Source(StorageId::Table(TableId(1)), EntryLayout::Row);
	let cold = EntryKind::Source(StorageId::Table(TableId(2)), EntryLayout::Row);

	for key in 0..DEEP_KEYS {
		write(&actor.commit, deep, &ek(&format!("deep-k{key}")), 1, "x");
	}
	write(&actor.commit, cold, &ek("cold-k"), COLD_VERSION, "x");

	for _ in 0..SLICES {
		actor.sweep_slice(budget);
	}

	let pending = actor.commit.list_entry_kinds_by_oldest_pending();
	assert!(
		pending.contains(&deep),
		"the deep kind must still hold the oldest pending version after every slice, otherwise it \
		 stopped ranking ahead of the cold kind and this never exercised the cursor at all"
	);
	assert!(
		(0..DEEP_KEYS).any(|key| matches!(
			actor.commit.get(deep, ek(&format!("deep-k{key}")).as_ref(), CommitVersion(1)),
			VersionedGetResult::Value { version, .. } if version == CommitVersion(1)
		)),
		"the deep kind must still hold the oldest pending version after every slice, otherwise it \
		 stopped ranking ahead of the cold kind and this never exercised the cursor at all"
	);
	assert!(
		!pending.contains(&cold),
		"the cold write is still pending after {SLICES} slices, so every slice restarted at the deep \
		 kind the ranking puts first and never resumed past the kind it was cut off in"
	);
}

#[test]
fn a_slice_with_no_resume_point_serves_the_kind_holding_the_oldest_pending_write() {
	let budget = budget_for(&["k".to_string()], "v");

	for oldest in 0..KINDS_OLDEST {
		let (actor, _guard) = build_engine(Arc::new(AllPersistent), Some(CommitVersion(1_000_000)));
		let kinds: Vec<EntryKind> = (0..KINDS_OLDEST)
			.map(|i| EntryKind::Source(StorageId::Table(TableId(i + 1)), EntryLayout::Row))
			.collect();
		for (index, kind) in kinds.iter().enumerate() {
			let version = if index as u64 == oldest {
				OLD_VERSION
			} else {
				YOUNG_VERSION
			};
			write(&actor.commit, *kind, &ek("k"), version, "v");
		}

		actor.sweep_slice(budget);

		let pending = actor.commit.list_entry_kinds_by_oldest_pending();
		assert!(
			!pending.contains(&kinds[oldest as usize]),
			"a budget covering exactly one entry must buy the kind holding the oldest pending \
			 write, but the kind at version {OLD_VERSION} was left pending while a younger kind \
			 took the slice; durable through is the minimum over kinds, so serving anything \
			 but the oldest cannot advance it"
		);
		for (index, kind) in kinds.iter().enumerate() {
			if index as u64 == oldest {
				continue;
			}
			assert!(
				pending.contains(kind),
				"the budget covered one entry, so no kind younger than the oldest may have \
				 been served in the same slice"
			);
			assert!(
				matches!(
					actor.commit.get(*kind, ek("k").as_ref(), CommitVersion(YOUNG_VERSION)),
					VersionedGetResult::Value { version, .. } if version == CommitVersion(YOUNG_VERSION)
				),
				"the budget covered one entry, so no kind younger than the oldest may have \
				 been served in the same slice"
			);
		}
	}
}

impl FlushEngine {
	fn sweep(&self, cutoff: CommitVersion) {
		let mut guard = self.sweep_lock.lock();
		guard.resume_keys.clear();
		while self
			.sweep_once(&mut guard, cutoff, FLUSH_BYTE_BUDGET)
			.expect("flush sweep: persist failed on a live persistent tier")
			.0
			.is_yielded()
		{}
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{
		Arc, Condvar, Mutex,
		atomic::{AtomicBool, AtomicU64, Ordering},
	},
	thread::spawn,
};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId},
};
use reifydb_runtime::{actor::system::ActorSystem, context::clock::Clock, shutdown::Shutdown};
use reifydb_sqlite::SqliteConfig;
use reifydb_testing::keyspace::state_key;
use reifydb_value::{byte_size::ByteSize, util::hash::Hash128, value::duration::Duration};

use crate::{
	api::{Flush, StateRead, StateWrite},
	cache::PointCacheMetrics,
	config::{BufferedDiskConfig, BufferedDiskWiring, OperatorPersistentConfig},
	error::StoreOperatorError,
	flush::FlushProbe,
	hooks::{Continue, FlushHooks},
	persistent::{
		PersistentTier,
		testing::{PersistentHooks, ReadOutcome, TestingPersistent},
	},
	store::buffered_disk::BufferedDiskOperatorStore,
	types::OperatorWrite,
};

const OP: OperatorId = OperatorId(31);
const CACHED: KeyspaceId = KeyspaceId::JOIN_ROW_FORGET;
const UNCACHED: KeyspaceId = KeyspaceId::JOIN_LEFT;
const FLUSH_EVERY: Duration = Duration::from_seconds_const(300);
const WAIT: std::time::Duration = std::time::Duration::from_secs(10);

#[derive(Default)]
struct Gate {
	gets: AtomicU64,
	measures: AtomicU64,
}

impl Gate {
	fn sqlite_reads(&self) -> u64 {
		self.gets.load(Ordering::SeqCst) + self.measures.load(Ordering::SeqCst)
	}
}

impl PersistentHooks for Gate {
	fn on_get(&self, _operator: OperatorId, _key: &GroupStateKey) -> ReadOutcome {
		self.gets.fetch_add(1, Ordering::SeqCst);
		ReadOutcome::Clean
	}

	fn on_measure(&self, _operator: OperatorId) -> Result<(), StoreOperatorError> {
		self.measures.fetch_add(1, Ordering::SeqCst);
		Ok(())
	}
}

#[derive(Default)]
struct SettleGate {
	armed: AtomicBool,
	reached: (Mutex<bool>, Condvar),
	released: (Mutex<bool>, Condvar),
}

impl SettleGate {
	fn wait_reached(&self) {
		let (lock, signal) = &self.reached;
		let guard = signal.wait_timeout_while(lock.lock().unwrap(), WAIT, |reached| !*reached).unwrap().0;
		assert!(*guard, "the flush never reached the point after settle");
	}

	fn release(&self) {
		let (lock, signal) = &self.released;
		*lock.lock().unwrap() = true;
		signal.notify_all();
	}
}

impl FlushHooks for SettleGate {
	fn on_settled(&self) -> Continue {
		// The armed flush parks after the buffer dropped its frozen rows, so only sqlite or the cache can
		// answer.
		if !self.armed.swap(false, Ordering::SeqCst) {
			return Continue::Yes;
		}
		{
			let (lock, signal) = &self.reached;
			*lock.lock().unwrap() = true;
			signal.notify_all();
		}
		let (lock, signal) = &self.released;
		let _released = signal.wait_while(lock.lock().unwrap(), |released| !*released).unwrap();
		Continue::Yes
	}
}

#[derive(Default)]
struct ReleaseGate {
	armed: AtomicBool,
	reached: (Mutex<bool>, Condvar),
	released: (Mutex<bool>, Condvar),
}

impl ReleaseGate {
	fn wait_reached(&self) {
		let (lock, signal) = &self.reached;
		let guard = signal.wait_timeout_while(lock.lock().unwrap(), WAIT, |reached| !*reached).unwrap().0;
		assert!(*guard, "the flush never reached the point where settle lets go of the frozen rows");
	}

	fn release(&self) {
		let (lock, signal) = &self.released;
		*lock.lock().unwrap() = true;
		signal.notify_all();
	}
}

impl FlushHooks for ReleaseGate {
	fn on_released(&self) -> Continue {
		// The armed flush parks the instant the buffer drops its frozen rows, before anything after settle
		// runs.
		if !self.armed.swap(false, Ordering::SeqCst) {
			return Continue::Yes;
		}
		{
			let (lock, signal) = &self.reached;
			*lock.lock().unwrap() = true;
			signal.notify_all();
		}
		let (lock, signal) = &self.released;
		let _released = signal.wait_while(lock.lock().unwrap(), |released| !*released).unwrap();
		Continue::Yes
	}
}

fn open_with(
	config: &SqliteConfig,
	gate: Arc<Gate>,
	probe: FlushProbe,
	point_cache: ByteSize,
) -> BufferedDiskOperatorStore {
	let tier = PersistentTier::Testing(TestingPersistent::over_tier(PersistentTier::sqlite(config.clone()), gate));
	BufferedDiskOperatorStore::new(
		BufferedDiskConfig {
			flush_interval: FLUSH_EVERY,
			point_cache,
			..BufferedDiskConfig::default()
		},
		BufferedDiskWiring {
			persistent: OperatorPersistentConfig::opened(tier),
			spawner: ActorSystem::testing(Clock::testing()).spawner(),
			hooks: probe,
		},
	)
}

fn open(config: &SqliteConfig, gate: Arc<Gate>) -> BufferedDiskOperatorStore {
	open_with(config, gate, FlushProbe::Off, BufferedDiskConfig::default().point_cache)
}

fn group() -> GroupId {
	GroupId::hashed(Hash128(3))
}

fn key(keyspace: KeyspaceId, seed: u64) -> GroupStateKey {
	let encoded: EncodedKey = state_key(group(), keyspace, seed);
	GroupStateKey::bound_unchecked(encoded)
}

fn insert(keyspace: KeyspaceId, seed: u64, body: &str) -> OperatorWrite {
	OperatorWrite::Insert {
		operator: OP,
		key: key(keyspace, seed),
		post: EncodedPodRow::new(body.as_bytes()),
	}
}

fn replace(keyspace: KeyspaceId, seed: u64, body: &str) -> OperatorWrite {
	OperatorWrite::Replace {
		operator: OP,
		key: key(keyspace, seed),
		post: EncodedPodRow::new(body.as_bytes()),
	}
}

fn remove(keyspace: KeyspaceId, seed: u64) -> OperatorWrite {
	OperatorWrite::Remove {
		operator: OP,
		key: key(keyspace, seed),
	}
}

fn apply(store: &BufferedDiskOperatorStore, writes: &[OperatorWrite]) {
	store.apply_batch_with_checkpoints(writes, &[], &[], &[], None).unwrap();
}

fn forget(store: &BufferedDiskOperatorStore, group: GroupId) {
	store.apply_batch_with_checkpoints(&[], &[], &[], &[(OP, group)], None).unwrap();
}

fn read(store: &BufferedDiskOperatorStore, keyspace: KeyspaceId, seed: u64) -> Option<String> {
	let got = store.state_get(OP, &[key(keyspace, seed)]).unwrap().pop().flatten();
	let exists = store.state_exists(&[(OP, key(keyspace, seed))]).unwrap()[0];
	assert_eq!(got.is_some(), exists, "state_get and state_exists disagree on seed {seed}");
	got.map(|row| String::from_utf8(row.body().to_vec()).expect("test bodies are utf8"))
}

fn metrics(store: &BufferedDiskOperatorStore) -> PointCacheMetrics {
	store.flush.point_cache().metrics()
}

fn first_life(config: &SqliteConfig, writes: &[OperatorWrite]) {
	let store = open(config, Arc::new(Gate::default()));
	apply(&store, writes);
	store.flush_all();
	store.shutdown().unwrap();
}

#[test]
fn a_flushed_row_of_a_cached_keyspace_is_served_without_sqlite() {
	// Without the write-through fill every hot point read after a flush costs a sqlite lookup.
	let (config, _guard) = SqliteConfig::in_memory();
	let gate = Arc::new(Gate::default());
	let store = open(&config, gate.clone());
	apply(&store, &[insert(CACHED, 1, "row")]);
	store.flush_all();
	let before = gate.sqlite_reads();
	let hits = metrics(&store).hits;
	assert_eq!(read(&store, CACHED, 1).as_deref(), Some("row"));
	assert_eq!(gate.sqlite_reads(), before, "a cached row must be answered without sqlite");
	assert_eq!(metrics(&store).hits - hits, 2, "state_get and state_exists must both hit");
}

#[test]
fn a_key_of_an_uncached_keyspace_is_never_cached() {
	// Caching every keyspace spends the budget on cold keys and evicts the hot ones c1 chose.
	let (config, _guard) = SqliteConfig::in_memory();
	let gate = Arc::new(Gate::default());
	let store = open(&config, gate.clone());
	apply(&store, &[insert(UNCACHED, 1, "row")]);
	store.flush_all();
	assert_eq!(metrics(&store).entries, 0, "a key outside the cached keyspaces must not enter the cache");
	assert_eq!(metrics(&store).puts, 0);
	let before = gate.sqlite_reads();
	assert_eq!(read(&store, UNCACHED, 1).as_deref(), Some("row"));
	assert!(gate.sqlite_reads() > before, "an uncached keyspace must still be read from sqlite");
	assert_eq!(metrics(&store).hits + metrics(&store).misses, 0, "an uncached keyspace must not touch the cache");
}

#[test]
fn a_remove_drops_the_cached_row() {
	// A cache that ignores removes keeps serving a row sqlite already deleted.
	let (config, _guard) = SqliteConfig::in_memory();
	let gate = Arc::new(Gate::default());
	let store = open(&config, gate.clone());
	apply(&store, &[insert(CACHED, 1, "row")]);
	store.flush_all();
	assert_eq!(read(&store, CACHED, 1).as_deref(), Some("row"));
	apply(&store, &[remove(CACHED, 1)]);
	store.flush_all();
	assert_eq!(metrics(&store).entries, 0, "the removed key must leave the cache");
	assert_eq!(metrics(&store).removes, 1);
	let before = gate.sqlite_reads();
	assert_eq!(read(&store, CACHED, 1), None, "a removed key must read none");
	assert!(gate.sqlite_reads() > before, "with no cached entry the read must fall through to sqlite");
}

#[test]
fn a_remove_of_a_key_the_cache_never_held_counts_no_remove() {
	// Counting every remove the flush carries reports cache work that never happened.
	let (config, _guard) = SqliteConfig::in_memory();
	let gate = Arc::new(Gate::default());
	let store = open_with(&config, gate.clone(), FlushProbe::Off, ByteSize::from_kib(16));
	apply(&store, &[insert(CACHED, 1, &"x".repeat(4096))]);
	store.flush_all();
	assert_eq!(metrics(&store).refused, 1, "the row must be stored but never cached");
	apply(&store, &[remove(CACHED, 1)]);
	store.flush_all();
	assert_eq!(metrics(&store).removes, 0, "a remove that drops no cached entry must not be counted");
}

#[test]
fn a_write_and_a_forget_of_its_group_in_one_flush_reads_none() {
	// Applying the forget before the writes leaves the cache holding a row the persisted forget deleted.
	let (config, _guard) = SqliteConfig::in_memory();
	let gate = Arc::new(Gate::default());
	let store = open(&config, gate.clone());
	apply(&store, &[insert(CACHED, 1, "row")]);
	forget(&store, group());
	store.flush_all();
	assert_eq!(read(&store, CACHED, 1), None, "a forgotten group must read none after its flush");
	assert_eq!(metrics(&store).entries, 0, "the forget must clear the row the same batch wrote");
	assert_eq!(metrics(&store).retain_passes, 1, "drops and forgets must run as one retain pass");
}

#[test]
fn a_dropped_operator_frees_its_cached_rows_at_its_flush() {
	// Leaving a dropped operator's rows for the sweep keeps dead bytes inside the budget that live rows need.
	let (config, _guard) = SqliteConfig::in_memory();
	let gate = Arc::new(Gate::default());
	let store = open(&config, gate.clone());
	apply(&store, &[insert(CACHED, 1, "row")]);
	store.flush_all();
	assert_eq!(metrics(&store).entries, 1, "the flushed row must be cached before the drop");
	store.drop_operator(OP).unwrap();
	store.flush_all();
	assert_eq!(metrics(&store).entries, 0, "the drop's flush must free every cached row of the dropped operator");
	assert_eq!(metrics(&store).retain_passes, 1, "the drop must be applied by the retain pass");
	assert_eq!(
		metrics(&store).retain_entries,
		1,
		"the retain pass must count the entries it removed, not the ones it looked at"
	);
}

#[test]
fn the_retain_pass_counts_only_the_entries_it_removed() {
	// Counting every entry the pass visits reports removals that never happened.
	let (config, _guard) = SqliteConfig::in_memory();
	let gate = Arc::new(Gate::default());
	let store = open(&config, gate.clone());
	let other = GroupStateKey::bound_unchecked(state_key(GroupId::hashed(Hash128(4)), CACHED, 1));
	apply(
		&store,
		&[
			insert(CACHED, 1, "forgotten"),
			OperatorWrite::Insert {
				operator: OP,
				key: other,
				post: EncodedPodRow::new(b"kept"),
			},
		],
	);
	store.flush_all();
	assert_eq!(metrics(&store).entries, 2);
	forget(&store, group());
	store.flush_all();
	assert_eq!(metrics(&store).entries, 1, "the other group's row must stay cached");
	assert_eq!(metrics(&store).retain_entries, 1, "the pass looked at two entries but removed one");
}

#[test]
fn the_cache_holds_a_flushed_row_before_the_flush_lets_go_of_it() {
	// Filling after settle leaves a window where the buffer no longer holds the row and the cache not yet.
	let (config, _guard) = SqliteConfig::in_memory();
	let gate = Arc::new(Gate::default());
	let settle = Arc::new(SettleGate::default());
	let store = open_with(
		&config,
		gate.clone(),
		FlushProbe::Testing(settle.clone()),
		BufferedDiskConfig::default().point_cache,
	);
	apply(&store, &[insert(CACHED, 1, "row")]);
	settle.armed.store(true, Ordering::SeqCst);
	let flusher = {
		let store = store.clone();
		spawn(move || store.flush_all())
	};
	settle.wait_reached();
	let before = gate.sqlite_reads();
	let seen = read(&store, CACHED, 1);
	let reads = gate.sqlite_reads() - before;
	settle.release();
	flusher.join().unwrap();
	assert_eq!(seen.as_deref(), Some("row"));
	assert_eq!(reads, 0, "a flushed and settled row must already be served by the cache");
}

#[test]
fn a_reader_never_sees_an_older_row_once_the_flush_lets_go_of_the_newer_one() {
	// Filling the cache after settle serves the previous flush's row while the buffer no longer holds the new one.
	let (config, _guard) = SqliteConfig::in_memory();
	let gate = Arc::new(Gate::default());
	let release = Arc::new(ReleaseGate::default());
	let store = open_with(
		&config,
		gate.clone(),
		FlushProbe::Testing(release.clone()),
		BufferedDiskConfig::default().point_cache,
	);
	apply(&store, &[insert(CACHED, 1, "old")]);
	store.flush_all();
	apply(&store, &[replace(CACHED, 1, "new")]);
	release.armed.store(true, Ordering::SeqCst);
	let flusher = {
		let store = store.clone();
		spawn(move || store.flush_all())
	};
	release.wait_reached();
	let seen = read(&store, CACHED, 1);
	release.release();
	flusher.join().unwrap();
	assert_eq!(
		seen.as_deref(),
		Some("new"),
		"once the flush lets go of the new row, no reader may get the old one back"
	);
}

#[test]
fn readers_never_write_the_cache() {
	// A read fill races the flush and can cache a row an in-flight remove is about to delete.
	let (config, _guard) = SqliteConfig::in_memory();
	first_life(&config, &[insert(CACHED, 1, "row")]);
	let gate = Arc::new(Gate::default());
	let store = open(&config, gate.clone());
	let before = gate.sqlite_reads();
	assert_eq!(read(&store, CACHED, 1).as_deref(), Some("row"));
	let first = gate.sqlite_reads() - before;
	assert_eq!(read(&store, CACHED, 1).as_deref(), Some("row"));
	let second = gate.sqlite_reads() - before - first;
	assert!(first > 0, "a row only in sqlite must be read from sqlite");
	assert_eq!(second, first, "the second read must still go to sqlite, a reader may not fill the cache");
	assert_eq!(metrics(&store).entries, 0);
	assert_eq!(metrics(&store).puts, 0);
	assert_eq!(metrics(&store).misses, 4, "each of the four cached-keyspace lookups must count a miss");
}

#[test]
fn the_cache_stays_within_its_budget_through_every_flush() {
	// A budget the metrics never enforce lets the cache grow until the process runs out of memory.
	let (config, _guard) = SqliteConfig::in_memory();
	let budget = ByteSize::from_kib(64);
	let store = open_with(&config, Arc::new(Gate::default()), FlushProbe::Off, budget);
	let body = "x".repeat(200);
	for round in 0..10u64 {
		let writes: Vec<OperatorWrite> =
			(0..200u64).map(|seed| insert(CACHED, round * 1000 + seed, &body)).collect();
		apply(&store, &writes);
		store.flush_all();
		let now = metrics(&store);
		assert_eq!(now.budget, budget, "the metrics must report the configured budget");
		assert!(
			now.resident <= now.budget,
			"round {round}: {} resident over a {} budget",
			now.resident,
			now.budget
		);
		assert!(
			now.payload < now.resident,
			"round {round}: resident must count the per-entry overhead on top of payload"
		);
	}
	let end = metrics(&store);
	assert!(end.entries > 0, "a full budget must still hold rows");
	assert!(end.evictions > 0, "2000 rows of 200 bytes must not fit in 64 KiB");
	assert_eq!(end.puts, 2000);
}

#[test]
fn a_row_bigger_than_a_shard_is_refused_counted_and_never_served_stale() {
	// A refused replace that keeps the old row serves a value sqlite already overwrote, and an uncounted one hides
	// a budget too small for the rows.
	let (config, _guard) = SqliteConfig::in_memory();
	let gate = Arc::new(Gate::default());
	let store = open_with(&config, gate.clone(), FlushProbe::Off, ByteSize::from_kib(16));
	apply(&store, &[insert(CACHED, 1, "small")]);
	store.flush_all();
	assert_eq!(metrics(&store).entries, 1);
	let big = "x".repeat(4096);
	apply(&store, &[replace(CACHED, 1, &big)]);
	store.flush_all();
	assert_eq!(metrics(&store).refused, 1, "a row bigger than one shard's budget must be counted as refused");
	assert_eq!(metrics(&store).entries, 0, "the refused replace must remove the old cached row");
	let before = gate.sqlite_reads();
	assert_eq!(
		read(&store, CACHED, 1).as_deref(),
		Some(big.as_str()),
		"the read must return the new row from sqlite"
	);
	assert!(gate.sqlite_reads() > before, "with the row refused the read must fall through to sqlite");
}

#[test]
fn a_row_written_after_a_drop_stays_readable_while_their_flush_lets_go_of_it() {
	// A drop marker that outlives the buffered row makes a stored row read as none, so its operator restarts from
	// nothing.
	let (config, _guard) = SqliteConfig::in_memory();
	let gate = Arc::new(Gate::default());
	let release = Arc::new(ReleaseGate::default());
	let store = open_with(
		&config,
		gate.clone(),
		FlushProbe::Testing(release.clone()),
		BufferedDiskConfig::default().point_cache,
	);
	store.drop_operator(OP).unwrap();
	apply(&store, &[insert(CACHED, 1, "row")]);
	release.armed.store(true, Ordering::SeqCst);
	let flusher = {
		let store = store.clone();
		spawn(move || store.flush_all())
	};
	release.wait_reached();
	let seen = read(&store, CACHED, 1);
	release.release();
	flusher.join().unwrap();
	assert_eq!(seen.as_deref(), Some("row"), "a row written after the drop must stay readable through settle");
	assert_eq!(read(&store, CACHED, 1).as_deref(), Some("row"), "the row must still read after the flush");
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc, Condvar, Mutex,
	atomic::{AtomicBool, AtomicU64, Ordering},
};

use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, group::GroupId},
};
use reifydb_runtime::{actor::system::ActorSystem, context::clock::Clock, shutdown::Shutdown};
use reifydb_sqlite::SqliteConfig;
use reifydb_testing::run::{await_until_advancing, settle_advancing};
use reifydb_value::{util::hash::Hash128, value::duration::Duration};

use crate::{
	api::{Flush, StateRead, StateWrite},
	config::{BufferLimits, BufferedDiskConfig, BufferedDiskWiring, OperatorPersistentConfig},
	error::StoreOperatorError,
	filter::{FILTER_KEYS_MIN, FILTER_SCAN_SLICE},
	flush::FlushProbe,
	hooks::{Continue, FlushHooks},
	persistent::{
		PersistentTier,
		testing::{PersistentHooks, ReadOutcome, TestingPersistent},
	},
	store::{
		buffered_disk::BufferedDiskOperatorStore,
		tests::buffered_disk::{insert, key, remove, state},
	},
	types::OperatorWrite,
};

mod os_threads;

const OP: OperatorId = OperatorId(21);
const FLUSH_EVERY: Duration = Duration::from_seconds_const(300);
const PAGE: Duration = Duration::from_milliseconds_const(5);
const WAIT: std::time::Duration = std::time::Duration::from_secs(10);

type Hold = fn(usize) -> bool;

#[derive(Default)]
struct Gate {
	hold: Mutex<Option<Hold>>,
	reached: (Mutex<bool>, Condvar),
	released: (Mutex<bool>, Condvar),
	gets: AtomicU64,
	measures: AtomicU64,
}

impl Gate {
	fn holding(hold: Hold) -> Arc<Self> {
		// The first key scan page whose length matches parks the build until the test releases it.
		let gate = Gate::default();
		*gate.hold.lock().unwrap() = Some(hold);
		Arc::new(gate)
	}

	fn wait_reached(&self) {
		let (lock, signal) = &self.reached;
		let guard = signal.wait_timeout_while(lock.lock().unwrap(), WAIT, |reached| !*reached).unwrap().0;
		assert!(*guard, "the filter build never reached the held key scan page");
	}

	fn release(&self) {
		let (lock, signal) = &self.released;
		*lock.lock().unwrap() = true;
		signal.notify_all();
	}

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

	fn on_key_scan(&self, _operator: OperatorId, len: usize) -> Result<(), StoreOperatorError> {
		let held = {
			let mut hold = self.hold.lock().unwrap();
			match *hold {
				Some(matches) if matches(len) => hold.take().is_some(),
				_ => false,
			}
		};
		if !held {
			return Ok(());
		}
		{
			let (lock, signal) = &self.reached;
			*lock.lock().unwrap() = true;
			signal.notify_all();
		}
		let (lock, signal) = &self.released;
		let _released = signal.wait_while(lock.lock().unwrap(), |released| !*released).unwrap();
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
		// The armed flush parks after the buffer dropped its frozen rows, so only the filter can know the key.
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

fn open(system: &ActorSystem, config: &SqliteConfig, gate: Arc<Gate>) -> BufferedDiskOperatorStore {
	open_probed(system, config, gate, FlushProbe::Off)
}

fn open_probed(
	system: &ActorSystem,
	config: &SqliteConfig,
	gate: Arc<Gate>,
	probe: FlushProbe,
) -> BufferedDiskOperatorStore {
	// Under DST the filter actor runs only while its actor system lives, so the caller must own the system.
	let tier = PersistentTier::Testing(TestingPersistent::over_tier(PersistentTier::sqlite(config.clone()), gate));
	BufferedDiskOperatorStore::new(
		BufferedDiskConfig {
			buffer: BufferLimits::default(),
			flush_interval: FLUSH_EVERY,
			..BufferedDiskConfig::default()
		},
		BufferedDiskWiring {
			persistent: OperatorPersistentConfig::opened(tier),
			spawner: system.spawner(),
			hooks: probe,
		},
	)
}

fn apply(store: &BufferedDiskOperatorStore, writes: &[OperatorWrite]) {
	store.apply_batch_with_checkpoints(writes, &[], &[], &[], None).unwrap();
}

fn forget(store: &BufferedDiskOperatorStore, group: GroupId) {
	store.apply_batch_with_checkpoints(&[], &[], &[], &[(OP, group)], None).unwrap();
}

fn inserts(seeds: impl IntoIterator<Item = u64>) -> Vec<OperatorWrite> {
	seeds.into_iter().map(|seed| insert(OP, seed, "row")).collect()
}

fn first_life(config: &SqliteConfig, writes: &[OperatorWrite]) {
	let store = open(&ActorSystem::testing(Clock::testing()), config, Arc::new(Gate::default()));
	apply(&store, writes);
	store.flush_all();
	store.shutdown().unwrap();
}

fn found(store: &BufferedDiskOperatorStore, seed: u64) -> bool {
	let got = store.state_get(OP, &[state(seed)]).unwrap().pop().flatten().is_some();
	let exists = store.state_exists(&[(OP, state(seed))]).unwrap()[0];
	assert_eq!(got, exists, "state_get and state_exists disagree on seed {seed}");
	got
}

fn all_found(store: &BufferedDiskOperatorStore, seeds: impl IntoIterator<Item = u64>) -> Vec<u64> {
	let seeds: Vec<u64> = seeds.into_iter().collect();
	let probes: Vec<(OperatorId, GroupStateKey)> = seeds.iter().map(|seed| (OP, state(*seed))).collect();
	let exists = store.state_exists(&probes).unwrap();
	seeds.into_iter().zip(exists).filter(|(_, exists)| !exists).map(|(seed, _)| seed).collect()
}

fn wait_builds(system: &ActorSystem, store: &BufferedDiskOperatorStore, builds: u64) {
	let what = format!("the operator key filter never finished build {builds}");
	await_until_advancing(system, PAGE, &what, || (store.flush.filters().metrics().builds >= builds).then_some(()));
}

fn lowest_fresh_seed(taken: impl IntoIterator<Item = u64>) -> u64 {
	let lowest_taken = taken.into_iter().map(key).min().expect("at least one taken seed");
	let fresh = [0u64, u64::MAX].into_iter().min_by_key(|seed| key(*seed)).unwrap();
	assert!(key(fresh) < lowest_taken, "the fresh key must sort before every scanned key");
	fresh
}

#[test]
fn a_key_in_sqlite_is_found_while_the_boot_build_runs_and_after_it_lands() {
	// A filter that answers absent before its first scan finished hides every row written in an earlier life.
	let (config, _guard) = SqliteConfig::in_memory();
	first_life(&config, &inserts([7]));
	let gate = Gate::holding(|_| true);
	let system = ActorSystem::testing(Clock::testing());
	let store = open(&system, &config, gate.clone());
	assert!(found(&store, 7), "the boot read must reach sqlite before any build exists");
	gate.wait_reached();
	assert!(found(&store, 7), "a not ready filter must send the miss to sqlite");
	gate.release();
	wait_builds(&system, &store, 1);
	assert!(found(&store, 7), "the built filter must hold every key the scan saw");
	assert!(!found(&store, 8));
}

#[test]
fn a_key_flushed_while_the_build_scans_past_it_is_found_after_the_swap() {
	// The scan cursor is already past the fresh key, so only the insert path can put it in the new filter.
	let (config, _guard) = SqliteConfig::in_memory();
	let taken = 1..=(FILTER_SCAN_SLICE as u64 + 100);
	first_life(&config, &inserts(taken.clone()));
	let fresh = lowest_fresh_seed(taken.clone());
	let gate = Gate::holding(|len| len == FILTER_SCAN_SLICE);
	let system = ActorSystem::testing(Clock::testing());
	let store = open(&system, &config, gate.clone());
	assert!(found(&store, 1));
	gate.wait_reached();
	apply(&store, &inserts([fresh]));
	store.flush_all();
	gate.release();
	wait_builds(&system, &store, 1);
	assert!(found(&store, fresh), "a key flushed behind the scan cursor must survive the swap");
	assert_eq!(all_found(&store, taken), Vec::<u64>::new(), "every scanned key must stay present");
}

#[test]
fn a_key_flushed_after_the_scan_ends_but_before_the_swap_is_found() {
	// Between the last page and the swap nothing scans, so the flush must feed the filter that is about to go live.
	let (config, _guard) = SqliteConfig::in_memory();
	let taken = 1..=10u64;
	first_life(&config, &inserts(taken.clone()));
	let fresh = lowest_fresh_seed(taken.clone());
	let gate = Gate::holding(|len| len < FILTER_SCAN_SLICE);
	let system = ActorSystem::testing(Clock::testing());
	let store = open(&system, &config, gate.clone());
	assert!(found(&store, 1));
	gate.wait_reached();
	apply(&store, &inserts([fresh]));
	store.flush_all();
	gate.release();
	wait_builds(&system, &store, 1);
	assert!(found(&store, fresh), "a key flushed after the final page must be in the swapped filter");
	assert_eq!(all_found(&store, taken), Vec::<u64>::new());
}

#[test]
fn an_absent_key_is_answered_without_sqlite_once_the_filter_is_ready() {
	// Without the filter every never-written probe costs a sqlite lookup, which is the load r2 removes.
	let (config, _guard) = SqliteConfig::in_memory();
	first_life(&config, &inserts(1..=10));
	let gate = Arc::new(Gate::default());
	let system = ActorSystem::testing(Clock::testing());
	let store = open(&system, &config, gate.clone());
	assert!(found(&store, 1));
	wait_builds(&system, &store, 1);
	let before = gate.sqlite_reads();
	let absent_before = store.flush.filters().metrics().absent_keys;
	for seed in 100..120 {
		assert!(!found(&store, seed));
	}
	assert_eq!(gate.sqlite_reads(), before, "a ready filter must answer never-written keys without sqlite");
	assert_eq!(store.flush.filters().metrics().absent_keys - absent_before, 40);
	apply(&store, &inserts([200]));
	store.flush_all();
	assert!(found(&store, 200), "a key flushed while ready must be added before the buffer lets go of it");
	assert!(gate.sqlite_reads() > before, "a present key must still be read from sqlite");
}

#[test]
fn a_removed_or_forgotten_key_inserted_again_is_found() {
	// A filter that shrinks on remove or forget can drop a sibling key or the key's second life.
	let (config, _guard) = SqliteConfig::in_memory();
	first_life(&config, &inserts([1]));
	let system = ActorSystem::testing(Clock::testing());
	let store = open(&system, &config, Arc::new(Gate::default()));
	assert!(found(&store, 1));
	wait_builds(&system, &store, 1);
	apply(&store, &inserts([5, 6]));
	store.flush_all();
	apply(&store, &[remove(OP, 5)]);
	store.flush_all();
	assert!(!found(&store, 5));
	assert!(found(&store, 6), "removing one key must not hide a sibling");
	apply(&store, &inserts([5]));
	store.flush_all();
	assert!(found(&store, 5), "a key removed then inserted again must be found");
	forget(&store, GroupId::hashed(Hash128(3)));
	store.flush_all();
	assert!(!found(&store, 5));
	apply(&store, &inserts([5]));
	store.flush_all();
	assert!(found(&store, 5), "a key forgotten then inserted again must be found");
}

#[test]
fn every_flushed_key_is_found_after_a_stale_rebuild() {
	// A rebuild that does not rescan sqlite keeps only keys flushed after it began and loses everything older.
	let (config, _guard) = SqliteConfig::in_memory();
	first_life(&config, &inserts([1]));
	let gate = Arc::new(Gate::default());
	let system = ActorSystem::testing(Clock::testing());
	let store = open(&system, &config, gate.clone());
	assert!(found(&store, 1));
	wait_builds(&system, &store, 1);
	apply(&store, &inserts(1000..1900));
	store.flush_all();
	wait_builds(&system, &store, 2);
	assert_eq!(all_found(&store, [1].into_iter().chain(1000..1900)), Vec::<u64>::new());
	let before = gate.sqlite_reads();
	for seed in 5000..5005 {
		assert!(!found(&store, seed));
	}
	assert_eq!(gate.sqlite_reads(), before, "the rebuilt filter must be ready and answer absent keys itself");
}

#[test]
fn a_dropped_operator_recreated_under_its_id_finds_keys_written_after_the_drop() {
	// A build that began before the drop must not swap its stale filter into the recreated operator.
	let (config, _guard) = SqliteConfig::in_memory();
	first_life(&config, &inserts([1]));
	let gate = Gate::holding(|_| true);
	let system = ActorSystem::testing(Clock::testing());
	let store = open(&system, &config, gate.clone());
	assert!(found(&store, 1));
	gate.wait_reached();
	store.drop_operator(OP).unwrap();
	apply(&store, &inserts([2]));
	store.flush_all();
	gate.release();
	wait_builds(&system, &store, 1);
	assert!(found(&store, 2), "a key written after the drop must be found by the recreated operator");
	assert!(!found(&store, 1), "a key of the dropped operator must stay gone");
}

#[test]
fn a_large_operator_answers_absent_keys_without_sqlite_from_its_first_build() {
	// A first build sized at the floor instead of the stored key count is overfull, sends every probe to sqlite and
	// rebuilds at once.
	let (config, _guard) = SqliteConfig::in_memory();
	let stored = FILTER_KEYS_MIN * 5;
	first_life(&config, &inserts(1..=stored));
	let gate = Arc::new(Gate::default());
	let system = ActorSystem::testing(Clock::testing());
	let store = open(&system, &config, gate.clone());
	assert!(found(&store, 1));
	wait_builds(&system, &store, 1);
	let before = gate.sqlite_reads();
	for seed in (stored + 1000)..(stored + 1100) {
		assert!(!found(&store, seed));
	}
	assert_eq!(
		gate.sqlite_reads(),
		before,
		"the first filter of a large operator must answer never-written keys itself"
	);
	settle_advancing(&system, PAGE, Duration::from_milliseconds_const(200));
	assert_eq!(
		store.flush.filters().metrics().builds,
		1,
		"a first build sized from the key count must not need a second scan"
	);
}

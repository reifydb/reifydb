// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	mem::discriminant,
	sync::{
		Arc, Barrier,
		atomic::{AtomicU64, Ordering},
	},
	thread,
	thread::sleep,
};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	default,
	interface::{catalog::storage::StorageId, operator::OperatorSection, store::MultiVersionGet},
	key::row::partitioned::PartitionedRowKey,
	testing::ProfileConfig,
	util::bloom::hash_item,
	wal::{CommitRecord, WalRecord},
};
use reifydb_runtime::{actor::system::ActorSystem, context::clock::MockClock};
use reifydb_store_multi::MultiStore;
use reifydb_value::{
	byte_size::ByteSize,
	value::{Value, duration::Duration, partition::Partition, row_number::RowNumber},
};

use super::*;
use crate::{
	multi::{oracle::cleanup::cleanup_old_windows, transaction::version::VersionProvider},
	wal::{memory_wal, nop_wal},
};

const PINNED_WINDOW_SIZE: u64 = 500;
const NUM_CONCURRENT: usize = 100;
const ITERATIONS: usize = 10;
const THREADS: usize = 8;
const PER_THREAD: usize = 250;

#[derive(Debug, Clone)]
struct MockVersionProvider {
	current: Arc<AtomicU64>,
}

impl MockVersionProvider {
	fn new(start: impl Into<CommitVersion>) -> Self {
		Self {
			current: Arc::new(AtomicU64::new(start.into().0)),
		}
	}

	fn advance_to(&self, version: CommitVersion) {
		self.current.fetch_max(version.0, Ordering::Relaxed);
	}
}

impl VersionProvider for MockVersionProvider {
	fn next(&self) -> Result<CommitVersion, ValueError> {
		Ok(CommitVersion(self.current.fetch_add(1, Ordering::Relaxed) + 1))
	}

	fn reserve(&self) -> Result<CommitVersion, ValueError> {
		Ok(CommitVersion(self.current.load(Ordering::Relaxed) + 1))
	}

	fn publish(&self, version: CommitVersion) {
		self.current.fetch_max(version.0, Ordering::Relaxed);
	}

	fn current(&self) -> Result<CommitVersion, ValueError> {
		Ok(CommitVersion(self.current.load(Ordering::Relaxed)))
	}
}

use std::ops::Bound;

use reifydb_core::{
	interface::catalog::{
		id::{index::IndexId, object::TableId},
		object::ObjectId,
	},
	key::{
		bound::{TaggedKeyBound, TaggedKeyBoundRange},
		catalog::index::IndexEntryKey,
	},
	value::index::encoded::EncodedIndexKey,
};

fn create_test_key(s: &str) -> TaggedKey {
	IndexEntryKey::new(
		ObjectId::Table(TableId::persistent(1)),
		IndexId::primary(1u64),
		EncodedIndexKey::new(s.as_bytes()),
	)
	.into()
}

fn create_test_range(start: &str, end: &str) -> TaggedKeyBoundRange {
	TaggedKeyBoundRange {
		start: Bound::Included(TaggedKeyBound::Key(create_test_key(start))),
		end: Bound::Excluded(TaggedKeyBound::Key(create_test_key(end))),
	}
}

struct PinnedWindowConfig;

impl GetConfig for PinnedWindowConfig {
	fn get_config(&self, key: ConfigKey) -> Value {
		match key {
			ConfigKey::OracleWindowSize => Value::Uint64(PINNED_WINDOW_SIZE),
			other => other.value_default(),
		}
	}

	fn get_config_at(&self, key: ConfigKey, _version: CommitVersion) -> Value {
		self.get_config(key)
	}
}

struct SmallStepConfig;

impl GetConfig for SmallStepConfig {
	fn get_config(&self, key: ConfigKey) -> Value {
		match key {
			ConfigKey::OracleLsnStep => Value::Uint64(8),
			other => other.value_default(),
		}
	}

	fn get_config_at(&self, key: ConfigKey, _version: CommitVersion) -> Value {
		self.get_config(key)
	}
}

fn create_test_oracle(start: impl Into<CommitVersion>) -> Oracle<MockVersionProvider> {
	build_oracle(start, Arc::new(ProfileConfig))
}

fn create_windowed_oracle(start: impl Into<CommitVersion>) -> Oracle<MockVersionProvider> {
	build_oracle(start, Arc::new(PinnedWindowConfig))
}

fn no_deltas() -> CowVec<Delta> {
	CowVec::new(vec![])
}

fn build_oracle(start: impl Into<CommitVersion>, config: Arc<dyn GetConfig>) -> Oracle<MockVersionProvider> {
	let clock = MockVersionProvider::new(start);
	let actor_system = ActorSystem::testing(Clock::testing());
	let spawner = actor_system.spawner();

	let time = Clock::Mock(MockClock::from_millis(1000));
	Oracle::new(
		clock,
		spawner,
		MultiStore::testing_memory(),
		time.clone(),
		VersionEpoch::new(),
		Rng::seeded(42),
		config,
		memory_wal(time).unwrap(),
		VecDeque::new(),
	)
}

#[test]
fn test_window_creation_and_indexing() {
	let oracle = create_test_oracle(0);

	let mut conflicts = ConflictManager::new();
	let key1 = create_test_key("key1");
	let key2 = create_test_key("key2");
	conflicts.mark_write(&key1);
	conflicts.mark_write(&key2);

	let (result, _) = oracle.new_commit(CommitVersion(1), conflicts, no_deltas(), None).unwrap();

	match result {
		CreateCommitResult::Success {
			version,
			..
		} => {
			assert!(version.0 >= 1);

			let inner = oracle.inner.read();
			assert!(!inner.time_windows.is_empty());
			let any_window_has_key1 = inner.time_windows.values().any(|w| w.modified_keys.contains(&key1));
			let any_window_has_key2 = inner.time_windows.values().any(|w| w.modified_keys.contains(&key2));
			assert!(any_window_has_key1);
			assert!(any_window_has_key2);
		}
		CreateCommitResult::Conflict(_) => panic!("Unexpected conflict for first transaction"),
		CreateCommitResult::TooOld => panic!("Unexpected TooOld for first transaction"),
	}
}

#[test]
fn test_key_indexing_multiple_windows() {
	let oracle = create_test_oracle(0);

	let key1 = create_test_key("key1");
	let key2 = create_test_key("key2");

	for i in 0..3 {
		let mut conflicts = ConflictManager::new();
		if i % 2 == 0 {
			conflicts.mark_write(&key1);
		} else {
			conflicts.mark_write(&key2);
		}

		let version_start = CommitVersion(i as u64 * 500 + 1);
		let (result, _) = oracle.new_commit(version_start, conflicts, no_deltas(), None).unwrap();
		assert!(matches!(result, CreateCommitResult::Success { .. }));
	}

	let inner = oracle.inner.read();

	let key1_window_count = inner.time_windows.values().filter(|w| w.modified_keys.contains(&key1)).count();
	assert!(key1_window_count >= 1);

	let key2_window_count = inner.time_windows.values().filter(|w| w.modified_keys.contains(&key2)).count();
	assert!(key2_window_count >= 1);
}

#[test]
fn test_range_operations_fallback() {
	let oracle = create_test_oracle(1);

	let key1 = create_test_key("key1");

	let mut conflicts1 = ConflictManager::new();
	conflicts1.mark_write(&key1);

	let (result1, _) = oracle.new_commit(CommitVersion(1), conflicts1, no_deltas(), None).unwrap();
	assert!(matches!(result1, CreateCommitResult::Success { .. }));

	let mut conflicts2 = ConflictManager::new();
	let range = create_test_range("a", "z");
	conflicts2.mark_range(range);
	conflicts2.mark_write(&create_test_key("other_key"));

	let (result2, _) = oracle.new_commit(CommitVersion(1), conflicts2, no_deltas(), None).unwrap();

	assert!(matches!(result2, CreateCommitResult::Conflict(_)));
}

#[test]
fn test_range_only_read_finds_conflict_in_older_window() {
	let oracle = create_windowed_oracle(749);

	let key_k = create_test_key("k");

	let mut conflicts1 = ConflictManager::new();
	conflicts1.mark_write(&key_k);
	let (r1, _) = oracle.new_commit(CommitVersion(1), conflicts1, no_deltas(), None).unwrap();
	let commit_v1 = match r1 {
		CreateCommitResult::Success {
			version: v,
			..
		} => v,
		_ => panic!("T1 should commit"),
	};
	assert_eq!(commit_v1, CommitVersion(750));

	{
		let inner = oracle.inner.read();
		assert!(
			inner.time_windows.contains_key(&CommitVersion(500)),
			"expected T1's window_start to be 500 (PINNED_WINDOW_SIZE=500); \
			 test assumptions invalidated"
		);
	}

	let mut conflicts2 = ConflictManager::new();
	conflicts2.mark_range(create_test_range("a", "z"));
	let (r2, _) = oracle.new_commit(CommitVersion(510), conflicts2, no_deltas(), None).unwrap();

	assert!(
		matches!(r2, CreateCommitResult::Conflict(_)),
		"T2's range read of 'k' must conflict with T1's write at version 750 > 510, \
		 but the !has_keys branch in oracle/mod.rs:225 skips windows whose \
		 window_start < read_version"
	);
}

#[test]
fn test_range_op_with_keys_scans_all_windows_not_just_bloom_matches() {
	let oracle = create_windowed_oracle(49);

	let key_alpha = create_test_key("alpha");
	let key_beta = create_test_key("beta");

	let mut conflicts_b = ConflictManager::new();
	conflicts_b.mark_write(&key_beta);
	let (r_b, _) = oracle.new_commit(CommitVersion(1), conflicts_b, no_deltas(), None).unwrap();
	let commit_v_b = match r_b {
		CreateCommitResult::Success {
			version: v,
			..
		} => v,
		_ => panic!("T_b should commit"),
	};
	assert_eq!(commit_v_b, CommitVersion(50));

	oracle.versions.advance_to(CommitVersion(749));

	let mut conflicts_a = ConflictManager::new();
	conflicts_a.mark_write(&key_alpha);
	let (r_a, _) = oracle.new_commit(CommitVersion(1), conflicts_a, no_deltas(), None).unwrap();
	let commit_v_a = match r_a {
		CreateCommitResult::Success {
			version: v,
			..
		} => v,
		_ => panic!("T_a should commit"),
	};
	assert_eq!(commit_v_a, CommitVersion(750));

	{
		let inner = oracle.inner.read();
		assert!(
			inner.time_windows.contains_key(&CommitVersion(0)),
			"expected T_b's window_start to be 0 (PINNED_WINDOW_SIZE=500); \
			 test assumptions invalidated"
		);
		assert!(
			inner.time_windows.contains_key(&CommitVersion(500)),
			"expected T_a's window_start to be 500 (PINNED_WINDOW_SIZE=500); \
			 test assumptions invalidated"
		);
	}

	let mut conflicts_3 = ConflictManager::new();
	conflicts_3.mark_write(&key_beta);
	conflicts_3.mark_range(create_test_range("a", "z"));
	let (r_3, _) = oracle.new_commit(CommitVersion(100), conflicts_3, no_deltas(), None).unwrap();

	assert!(
		matches!(r_3, CreateCommitResult::Conflict(_)),
		"T3's range 'a..z' overlaps T_a's write of 'alpha' (v=750 > 100), \
		 but T3's specific write key 'beta' only bloom-matches window @ 0. \
		 Range ops must force a scan of all kept windows, including window @ 500."
	);
}

#[test]
fn test_empty_conflict_manager() {
	let oracle = create_test_oracle(0);

	let conflicts = ConflictManager::new();

	let (result, _) = oracle.new_commit(CommitVersion(1), conflicts, no_deltas(), None).unwrap();

	match result {
		CreateCommitResult::Success {
			..
		} => {
			let inner = oracle.inner.read();
			let total_modified: usize = inner.time_windows.values().map(|w| w.modified_keys.len()).sum();
			assert_eq!(total_modified, 0);
		}
		CreateCommitResult::Conflict(_) => {
			panic!("Empty conflict manager should not cause conflicts")
		}
		CreateCommitResult::TooOld => panic!("Unexpected TooOld for empty conflict manager"),
	}
}

#[test]
fn test_write_write_conflict() {
	let oracle = create_test_oracle(1);

	let shared_key = create_test_key("shared_key");

	let mut conflicts1 = ConflictManager::new();
	conflicts1.mark_write(&shared_key);

	let (result1, _) = oracle.new_commit(CommitVersion(1), conflicts1, no_deltas(), None).unwrap();
	assert!(matches!(result1, CreateCommitResult::Success { .. }));

	let mut conflicts2 = ConflictManager::new();
	conflicts2.mark_write(&shared_key);

	let (result2, _) = oracle.new_commit(CommitVersion(1), conflicts2, no_deltas(), None).unwrap();

	assert!(matches!(result2, CreateCommitResult::Conflict(_)));
}

#[test]
fn test_read_write_conflict() {
	let oracle = create_test_oracle(1);

	let shared_key = create_test_key("shared_key");

	let mut conflicts1 = ConflictManager::new();
	conflicts1.mark_write(&shared_key);

	let (result1, _) = oracle.new_commit(CommitVersion(1), conflicts1, no_deltas(), None).unwrap();
	assert!(matches!(result1, CreateCommitResult::Success { .. }));

	let mut conflicts2 = ConflictManager::new();
	conflicts2.mark_read(&shared_key);

	let (result2, _) = oracle.new_commit(CommitVersion(1), conflicts2, no_deltas(), None).unwrap();

	assert!(matches!(result2, CreateCommitResult::Conflict(_)));
}

#[test]
fn test_concurrent_commits_dont_skip_done_until_versions() {
	for iteration in 0..ITERATIONS {
		let oracle = Arc::new(create_test_oracle(0));
		let mut handles = vec![];

		for i in 0..NUM_CONCURRENT {
			let oracle_clone = oracle.clone();

			let key = create_test_key(&format!("key_{}_{}", iteration, i));

			let handle = thread::spawn(move || {
				let mut conflicts = ConflictManager::new();
				conflicts.mark_write(&key);

				let (result, _) = oracle_clone
					.new_commit(CommitVersion(1), conflicts, no_deltas(), None)
					.unwrap();

				match result {
					CreateCommitResult::Success {
						version,
						..
					} => {
						if i % 3 == 0 {
							sleep(Duration::from_microseconds(100).unwrap().to_std());
						}
						oracle_clone.done_commit(version);
						Some(version)
					}
					CreateCommitResult::Conflict(_) => None,
					CreateCommitResult::TooOld => None,
				}
			});
			handles.push(handle);
		}

		let mut version_max = CommitVersion(0);
		let mut success_count = 0;
		for handle in handles {
			if let Some(v) = handle.join().unwrap() {
				version_max = version_max.max(v);
				success_count += 1;
			}
		}

		assert_eq!(
			success_count, NUM_CONCURRENT,
			"Expected {} successful commits, got {}",
			NUM_CONCURRENT, success_count
		);

		let reached = oracle.command.wait_for_mark_timeout(version_max, Duration::from_seconds(5).unwrap());
		assert!(reached, "done until did not reach {} within timeout", version_max.0);

		let done_until = oracle.command.done_until();
		assert_eq!(
			done_until, version_max,
			"Done until race condition detected! done_until={} but version_max={}. \
			 Some version was skipped.",
			done_until.0, version_max.0
		);
	}
}

#[test]
fn test_version_begin_ordering() {
	let oracle = Arc::new(create_test_oracle(0));
	let barrier = Arc::new(Barrier::new(10));

	let mut handles = vec![];

	for i in 0..10 {
		let oracle_clone = oracle.clone();
		let barrier_clone = barrier.clone();
		let key = create_test_key(&format!("order_key_{}", i));

		let handle = thread::spawn(move || {
			barrier_clone.wait();

			let mut conflicts = ConflictManager::new();
			conflicts.mark_write(&key);

			let (result, _) =
				oracle_clone.new_commit(CommitVersion(1), conflicts, no_deltas(), None).unwrap();

			if let CreateCommitResult::Success {
				version,
				..
			} = result
			{
				oracle_clone.done_commit(version);
				version
			} else {
				CommitVersion(0)
			}
		});
		handles.push(handle);
	}

	let mut versions: Vec<u64> = vec![];
	for handle in handles {
		let v = handle.join().unwrap();
		if v.0 > 0 {
			versions.push(v.0);
		}
	}

	versions.sort();
	for i in 1..versions.len() {
		assert_eq!(
			versions[i],
			versions[i - 1] + 1,
			"Version gap detected: {} -> {}. Versions should be contiguous.",
			versions[i - 1],
			versions[i]
		);
	}

	let expected = *versions.last().unwrap_or(&0);
	let reached = oracle.command.wait_for_mark_timeout(CommitVersion(expected), Duration::from_seconds(5).unwrap());
	assert!(reached, "done until did not reach {} within timeout", expected);

	let done_until = oracle.command.done_until();
	assert_eq!(done_until.0, expected, "Done until should be at highest committed version");
}

#[test]
fn sustained_concurrent_disjoint_commits_all_reach_done_until() {
	let oracle = Arc::new(create_test_oracle(0));
	let mut handles = vec![];

	for t in 0..THREADS {
		let oracle = oracle.clone();
		handles.push(thread::spawn(move || {
			let mut version_max = CommitVersion(0);
			for i in 0..PER_THREAD {
				let key = create_test_key(&format!("key_{}_{}", t, i));
				let mut conflicts = ConflictManager::new();
				conflicts.mark_write(&key);
				match oracle.new_commit(CommitVersion(1), conflicts, no_deltas(), None).unwrap().0 {
					CreateCommitResult::Success {
						version,
						..
					} => {
						oracle.done_commit(version);
						version_max = version_max.max(version);
					}
					other => panic!(
						"disjoint keys must never conflict, got variant {:?}",
						discriminant(&other)
					),
				}
			}
			version_max
		}));
	}

	let mut version_max = CommitVersion(0);
	for handle in handles {
		version_max = version_max.max(handle.join().unwrap());
	}

	let reached = oracle.command.wait_for_mark_timeout(version_max, Duration::from_seconds(5).unwrap());
	assert!(
		reached,
		"done_until stalled below {}; a commit was serviced without registering on \
		 done until or a waiter was never woken",
		version_max.0
	);
}

#[cfg(not(reifydb_single_threaded))]
#[test]
fn stop_joins_the_sequencer_thread_cleanly() {
	let mut oracle = create_test_oracle(0);

	let mut conflicts = ConflictManager::new();
	conflicts.mark_write(&create_test_key("pre_stop"));
	let (result, _) = oracle.new_commit(CommitVersion(1), conflicts, no_deltas(), None).unwrap();
	assert!(matches!(result, CreateCommitResult::Success { .. }));

	oracle.stop();
}

#[test]
fn test_writes_only_then_new_commit_skips_conflict_registration() {
	let oracle = create_test_oracle(1);
	let key = create_test_key("shared");

	let mut cm1 = ConflictManager::new();
	cm1.set_writes_only();
	cm1.rollback();
	cm1.mark_write(&key);
	assert!(
		cm1.get_write_keys().contains(&key),
		"rollback must reset ConflictMode to Tracking; otherwise the reused \
		 manager would silently drop mark_write and the oracle would register \
		 an empty window for this transaction"
	);

	let v1 = match oracle.new_commit(CommitVersion(1), cm1, no_deltas(), None).unwrap().0 {
		CreateCommitResult::Success {
			version: v,
			..
		} => v,
		other => panic!("T1 should commit, got variant {:?}", discriminant(&other)),
	};
	assert!(v1.0 >= 2, "T1's commit version should be at least 2, got {}", v1.0);

	let mut cm2 = ConflictManager::new();
	cm2.mark_read(&key);
	cm2.mark_write(&key);
	let (r2, _) = oracle.new_commit(CommitVersion(1), cm2, no_deltas(), None).unwrap();

	assert!(
		matches!(r2, CreateCommitResult::Conflict(_)),
		"T2's read+write of `shared` (read_version=1) must conflict with T1's \
		 write at v={}",
		v1.0
	);
}

#[test]
fn lsn_through_errs_low_keeps_its_answer_and_drops_only_older_entries() {
	let mut state = OracleState {
		time_windows: BTreeMap::new(),
		evicted_up_through: CommitVersion(0),
		commits_stopped: false,
		last_unchecked: CommitVersion(0),
		lsns: VecDeque::new(),
	};
	for (version, lsn) in [(5u64, 1u64), (4096, 7), (4100, 8), (8192, 12)] {
		state.note_lsn(CommitVersion(version), Lsn::new(lsn), default::query::ORACLE_LSN_STEP);
	}
	assert_eq!(
		state.lsns.iter().map(|(v, _)| v.0).collect::<Vec<_>>(),
		vec![5, 4096, 8192],
		"exactly one entry per 4096 step, the first commit of each"
	);
	assert_eq!(state.lsn_through(CommitVersion(4)), None, "nothing is saved below the first entry");
	assert_eq!(state.lsn_through(CommitVersion(8191)), Some(Lsn::new(7)), "the last entry at or below wins");
	assert_eq!(state.lsns.front().map(|(v, _)| v.0), Some(4096), "the answer stays for the next lookup");
	assert_eq!(state.lsn_through(CommitVersion(8191)), Some(Lsn::new(7)), "a repeat lookup is stable");
	assert_eq!(state.lsn_through(CommitVersion(u64::MAX)), Some(Lsn::new(12)));
	assert_eq!(state.lsns.len(), 1, "every entry before the answer is pruned");
}

#[test]
fn a_smaller_step_keeps_one_entry_per_step_and_still_errs_low() {
	let mut state = OracleState {
		time_windows: BTreeMap::new(),
		evicted_up_through: CommitVersion(0),
		commits_stopped: false,
		last_unchecked: CommitVersion(0),
		lsns: VecDeque::new(),
	};
	for (version, lsn) in [(5u64, 1u64), (8, 2), (9, 3), (16, 4)] {
		state.note_lsn(CommitVersion(version), Lsn::new(lsn), 8);
	}
	assert_eq!(
		state.lsns.iter().map(|(v, _)| v.0).collect::<Vec<_>>(),
		vec![5, 8, 16],
		"exactly one entry per step of 8, the first commit of each"
	);
	assert_eq!(state.lsn_through(CommitVersion(15)), Some(Lsn::new(2)), "the last entry at or below wins");
}

#[test]
fn a_commit_notes_its_lsn_at_the_configured_step() {
	let oracle = build_oracle(0, Arc::new(SmallStepConfig));
	for _ in 0..17 {
		oracle.new_commit(CommitVersion(1), ConflictManager::new(), no_deltas(), None).unwrap();
	}
	let noted: Vec<u64> = oracle.inner.read().lsns.iter().map(|(version, _)| version.0).collect();
	assert!(noted.len() >= 2, "17 commits cross at least two steps of 8, got {noted:?}");
	assert!(
		noted.windows(2).all(|pair| pair[0] / 8 < pair[1] / 8),
		"exactly one entry per step of 8, got {noted:?}"
	);
}

#[test]
fn a_new_window_starts_its_key_index_at_the_previous_windows_key_count() {
	let oracle = create_test_oracle(0);
	let mut state = oracle.inner.write();
	for version in 1..10u64 {
		let mut conflicts = ConflictManager::new();
		for index in 0..1000 {
			conflicts.mark_write(&create_test_key(&format!("v{version}-k{index}")));
		}
		state.add_committed_transaction(CommitVersion(version), conflicts, 10);
	}
	let previous = state.time_windows[&CommitVersion(0)].modified_keys.len();
	state.add_committed_transaction(CommitVersion(10), ConflictManager::new(), 10);

	let opened = state.time_windows[&CommitVersion(10)].modified_keys.capacity();
	assert!(opened >= previous, "the new window holds room for {opened} keys, the last one needed {previous}");
}

#[test]
fn an_evicted_window_is_handed_back_instead_of_freed_inside_the_hold() {
	let mut windows = BTreeMap::new();
	windows.insert(CommitVersion(0), CommittedWindow::new(CommitVersion(9), 0));
	windows.insert(CommitVersion(10), CommittedWindow::new(CommitVersion(19), 0));
	let mut evicted_up_through = CommitVersion(0);
	let mut evicted = Vec::new();

	cleanup_old_windows(&mut windows, &mut evicted_up_through, CommitVersion(9), &mut evicted);

	assert_eq!(evicted.len(), 1, "the window below the bound must come back to the caller");
	assert_eq!(evicted[0].version_max(), CommitVersion(9));
	assert_eq!(windows.len(), 1);
	assert_eq!(evicted_up_through, CommitVersion(9), "eviction must still raise the too-old bound inside the hold");
}

#[test]
fn a_presized_key_index_never_reserves_past_its_ceiling() {
	let index = ModifiedKeyIndex::with_capacity(4 * WINDOW_KEY_CAPACITY_MAX);

	assert!(
		index.capacity() <= 2 * WINDOW_KEY_CAPACITY_MAX,
		"a presize of four ceilings reserved {} slots, past the ceiling",
		index.capacity()
	);
}

#[test]
fn a_wal_off_commit_never_builds_a_log_record() {
	let segment = ByteSize::from_bytes(4096);
	let time = Clock::Mock(MockClock::from_millis(1000));
	let oracle = Oracle::new(
		MockVersionProvider::new(0),
		ActorSystem::testing(Clock::testing()).spawner(),
		MultiStore::testing_memory(),
		time.clone(),
		VersionEpoch::new(),
		Rng::seeded(42),
		Arc::new(ProfileConfig),
		nop_wal(segment).unwrap(),
		VecDeque::new(),
	);
	assert_eq!(oracle.wal.mode(), WalMode::Off, "the case needs a commit log that is switched off");

	let key = create_test_key("larger-than-a-segment");
	let bytes = EncodedBytes(CowVec::new(vec![7u8; 2 * segment.as_bytes() as usize]));
	let deltas = CowVec::new(vec![Delta::Set {
		key: key.clone(),
		bytes: bytes.clone(),
		pre: SetPre::Absent,
	}]);

	let (result, _) = oracle
		.advance_unchecked(deltas, None, ConflictManager::new())
		.expect("a wal off commit must never be rejected for a record the log does not keep");
	let CreateCommitResult::Success {
		version,
		lsn,
		..
	} = result
	else {
		panic!("an unchecked commit must succeed");
	};
	assert_eq!(lsn, Lsn::FIRST, "the switched off log must still hand out the next lsn");

	let read = oracle.store.get(&oracle.system_context(), &[key], version).unwrap();
	assert_eq!(
		read.into_iter().next().flatten().map(|row| row.bytes),
		Some(bytes),
		"the row must be installed at the commit version even though no record was built"
	);
}

#[test]
fn an_unchecked_commit_marks_the_oracle_and_a_flow_commit_does_not() {
	let oracle = Oracle::new(
		MockVersionProvider::new(0),
		ActorSystem::testing(Clock::testing()).spawner(),
		MultiStore::testing_memory(),
		Clock::Mock(MockClock::from_millis(1000)),
		VersionEpoch::new(),
		Rng::seeded(42),
		Arc::new(ProfileConfig),
		nop_wal(ByteSize::from_bytes(4096)).unwrap(),
		VecDeque::new(),
	);
	let set = |name: &str| {
		CowVec::new(vec![Delta::Set {
			key: create_test_key(name),
			bytes: EncodedBytes(CowVec::new(vec![1])),
			pre: SetPre::Absent,
		}])
	};

	let (result, _) = oracle
		.advance_unchecked(set("unchecked"), None, ConflictManager::new())
		.expect("the unchecked commit lands");
	let CreateCommitResult::Success {
		version: unchecked,
		..
	} = result
	else {
		panic!("an unchecked commit must succeed");
	};
	assert_eq!(
		oracle.inner.read().last_unchecked,
		unchecked,
		"an unchecked commit must mark the oracle, otherwise a checked commit trusts a stale old value"
	);

	let (flow, _lsn, _at, _deltas) =
		oracle.commit_deferred_flow(set("flow"), None, None).expect("the flow commit lands");
	assert!(flow > unchecked, "precondition: the flow commit is the later one");
	assert_eq!(
		oracle.inner.read().last_unchecked,
		unchecked,
		"a flow commit must leave the mark where the unchecked commit put it"
	);
}

fn deferred_flow_record(deltas: &CowVec<Delta>) -> Vec<u8> {
	let refs: Vec<&Delta> = deltas.iter().collect();
	let mut buf = Vec::new();
	CommitRecord::encode_refs(
		CommitVersion(0),
		SourceVersion(0),
		&refs,
		&OperatorSection::default(),
		&[],
		&mut buf,
	);
	buf
}

#[test]
fn a_deferred_flow_commit_older_than_the_evicted_window_still_commits() {
	let oracle = create_test_oracle(0);
	let (seeded, _) = oracle
		.new_commit(CommitVersion(0), ConflictManager::new(), no_deltas(), None)
		.expect("the seed commit lands");
	assert!(matches!(seeded, CreateCommitResult::Success { .. }), "the seed commit must land");
	let current = oracle.versions.current().expect("the current version is readable");
	oracle.inner.write().evicted_up_through = CommitVersion(current.0 + 1);
	let (stale, _) = oracle
		.new_commit(CommitVersion(0), ConflictManager::new(), no_deltas(), None)
		.expect("a stale checked commit returns a result");
	assert!(matches!(stale, CreateCommitResult::TooOld), "precondition: the window below is evicted");

	let deltas = no_deltas();
	let buf = deferred_flow_record(&deltas);
	let (version, _lsn, _at, _deltas) =
		oracle.commit_deferred_flow(deltas, Some(buf), None).expect("the flow commit lands");

	assert_eq!(version, CommitVersion(current.0 + 1), "the flow commit takes the next version");
}

#[test]
fn a_deferred_flow_commit_installs_its_stamped_record_without_reading_the_store() {
	let oracle = create_test_oracle(0);
	let key = create_test_key("stored");
	let old = EncodedBytes(CowVec::new(vec![1u8; 4]));
	let new = EncodedBytes(CowVec::new(vec![2u8; 4]));
	oracle.new_commit(
		CommitVersion(0),
		ConflictManager::new(),
		CowVec::new(vec![Delta::Set {
			key: key.clone(),
			bytes: old.clone(),
			pre: SetPre::Absent,
		}]),
		None,
	)
	.expect("the seed commit lands");
	let source = SourceVersion(42);
	let deltas = CowVec::new(vec![Delta::Set {
		key: key.clone(),
		bytes: new.clone(),
		pre: SetPre::Present(old.clone()),
	}]);
	let buf = deferred_flow_record(&deltas);

	let before = oracle.inner.read().last_unchecked;
	let (version, lsn, _at, _deltas) =
		oracle.commit_deferred_flow(deltas, Some(buf), Some(source)).expect("the flow commit lands");

	let record = oracle
		.wal
		.replay(Lsn::FIRST)
		.expect("the commit log replays from its first record")
		.map(|replayed| replayed.expect("every appended record decodes"))
		.find(|replayed| replayed.lsn == lsn)
		.map(|replayed| replayed.body)
		.expect("the flow commit must reach the log");
	let WalRecord::Multi(record) = record else {
		panic!("a flow commit logs a multi record");
	};
	assert_eq!(record.version, version, "the record must carry the commit version, not 0");
	assert_eq!(record.source, source, "the record must carry the stamped source, not 0");
	assert_eq!(
		record.deltas,
		vec![Delta::Set {
			key,
			bytes: new,
			pre: SetPre::Present(old),
		}]
	);
	assert_eq!(
		oracle.inner.read().last_unchecked,
		before,
		"a flow commit must not mark the oracle, otherwise every later checked commit reads its old values again"
	);
}

#[cfg(reifydb_assertions)]
#[test]
#[should_panic(expected = "commit_deferred_flow got a set with an unresolved pre")]
fn a_deferred_flow_commit_with_an_unresolved_pre_never_reaches_the_lock() {
	let oracle = create_test_oracle(0);
	let set = |pre| Delta::Set {
		key: create_test_key("unresolved"),
		bytes: EncodedBytes(CowVec::new(vec![3u8; 4])),
		pre,
	};
	let buf = deferred_flow_record(&CowVec::new(vec![set(SetPre::Absent)]));
	let _ = oracle.commit_deferred_flow(CowVec::new(vec![set(SetPre::Unknown)]), Some(buf), None);
}

impl ModifiedKeyIndex {
	pub(crate) fn contains(&self, key: &TaggedKey) -> bool {
		self.hashes.contains(&hash_item(key))
	}

	pub(crate) fn capacity(&self) -> usize {
		self.hashes.capacity()
	}
}

fn partition_writer(storage: StorageId, partition: Partition) -> ConflictManager {
	let mut writer = ConflictManager::new();
	writer.set_writes_only();
	writer.mark_write(&TaggedKey::PartitionedRow(PartitionedRowKey::new(storage, partition, RowNumber(1))));
	writer
}

fn one_set(name: &str) -> CowVec<Delta> {
	CowVec::new(vec![Delta::Set {
		key: create_test_key(name),
		bytes: EncodedBytes(CowVec::new(vec![1])),
		pre: SetPre::Absent,
	}])
}

#[test]
fn an_unchecked_commit_that_wrote_a_partition_conflicts_with_a_checked_reader_of_that_partition() {
	let oracle = create_test_oracle(1);
	let storage = StorageId::table(TableId::persistent(1));
	let partition = Partition::from_encoded(&[7]);

	oracle.advance_unchecked(one_set("row"), None, partition_writer(storage, partition.clone()))
		.expect("the unchecked commit lands");

	let mut reader = ConflictManager::new();
	reader.mark_member_read(storage, partition);
	reader.mark_write(&create_test_key("registry"));
	let (result, _) = oracle.new_commit(CommitVersion(1), reader, no_deltas(), None).unwrap();
	assert!(
		matches!(result, CreateCommitResult::Conflict(_)),
		"a commit that read the whole partition before the unchecked write must conflict, got variant {:?}",
		discriminant(&result)
	);

	let mut elsewhere = ConflictManager::new();
	elsewhere.mark_member_read(storage, Partition::from_encoded(&[8]));
	elsewhere.mark_write(&create_test_key("other"));
	let (result, _) = oracle.new_commit(CommitVersion(1), elsewhere, no_deltas(), None).unwrap();
	assert!(
		matches!(result, CreateCommitResult::Success { .. }),
		"a reader of another partition must commit, got variant {:?}",
		discriminant(&result)
	);
}

#[test]
fn an_unchecked_commit_that_wrote_no_partition_adds_no_window() {
	let oracle = create_test_oracle(1);

	oracle.advance_unchecked(one_set("plain"), None, ConflictManager::new()).expect("the unchecked commit lands");

	assert!(
		oracle.inner.read().time_windows.is_empty(),
		"an unchecked commit without a partition write must not grow the windows"
	);
}

#[test]
fn unchecked_partition_commits_evict_the_windows_no_reader_can_still_need() {
	let oracle = create_windowed_oracle(1);
	let storage = StorageId::table(TableId::persistent(1));

	for round in 0..(PINNED_WINDOW_SIZE * 4) {
		let (result, _) = oracle
			.advance_unchecked(
				one_set("row"),
				None,
				partition_writer(storage, Partition::from_encoded(&u128::to_be_bytes(round as u128))),
			)
			.expect("the unchecked commit lands");
		let CreateCommitResult::Success {
			version,
			..
		} = result
		else {
			panic!("an unchecked commit must succeed");
		};
		oracle.done_query(version);
		oracle.done_commit(version);
	}

	let windows = oracle.inner.read().time_windows.len();
	assert!(windows <= 2, "windows nobody can still read must be evicted, {windows} are held");
}

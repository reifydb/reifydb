// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, panic, sync::Arc, thread};

use reifydb_codec::key::encoded::EncodedKeyRange;
use reifydb_core::{
	delta::{RemoveAnnounce, SetPre},
	interface::{
		catalog::id::buffer::QueueId,
		store::{SingleVersionCommit, WalFloorCheckpoint},
	},
	key::{any::TaggedKey, queue::QueueDeduplicationKey},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_sqlite::SqliteTempPathGuard;

use super::{scan_page::ScanPage, *};
use crate::{SingleVersionRange, SingleVersionRangeRev, config::PersistentConfig};

const KEYS: usize = 3_000;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

struct NoWal;

impl WalFloorCheckpoint for NoWal {
	fn make_durable(&self, _through: Lsn) -> Result<(), ValueError> {
		Ok(())
	}

	fn saved_through(&self, _through: Lsn) -> Result<(), ValueError> {
		Ok(())
	}

	fn durable_head(&self) -> Result<Option<Lsn>, ValueError> {
		Ok(None)
	}

	fn appended_head(&self) -> Result<Option<Lsn>, ValueError> {
		panic!("not used by single")
	}
}

fn memory_with_persistent_sqlite(
	checkpoint: Arc<dyn WalFloorCheckpoint>,
) -> (StandardSingleStore, SqliteTempPathGuard) {
	let clock = Clock::testing();
	let actor_system = ActorSystem::testing(clock.clone());
	let spawner = actor_system.spawner();
	let (persistent, guard) = PersistentConfig::sqlite_in_memory(checkpoint);
	let store = StandardSingleStore::new(SingleStoreConfig {
		commit: Some(CommitBufferConfig {
			storage: SingleCommitBufferTier::memory(),
		}),
		persistent: Some(persistent),
		spawner,
		clock,
	})
	.unwrap();
	(store, guard)
}

fn key(name: &str) -> TaggedKey {
	QueueDeduplicationKey::new(QueueId(1), name.as_bytes().iter().map(|b| !b).collect::<Vec<u8>>()).into()
}

#[test]
fn a_flush_that_cannot_persist_stops_with_a_named_panic() {
	let (mut store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));

	let k = key("counter");
	SingleVersionCommit::commit(
		&mut store,
		CowVec::new(vec![Delta::Set {
			key: k.clone(),
			bytes: EncodedBytes(CowVec::new(b"7".to_vec())),
			pre: SetPre::Unknown,
		}]),
	)
	.unwrap();
	assert!(store.dirty.lock().contains_key(&k.encode()), "the write is pending a flush");

	store.persistent().expect("persistent tier configured").shutdown().unwrap();

	let payload = panic::catch_unwind(panic::AssertUnwindSafe(|| store.flush_pending_blocking()))
		.expect_err("a flush that cannot persist must never report the batch durable");
	let message = payload
		.downcast_ref::<String>()
		.cloned()
		.or_else(|| payload.downcast_ref::<&str>().map(|text| text.to_string()))
		.unwrap_or_default();
	assert!(
		message.starts_with("single flush could not persist 1 rows"),
		"a failed persist must stop the flush with a named panic, otherwise the rows live only in memory \
		 and the counters behind them are gone after a restart; panic was: {message:?}"
	);
}

struct RecordingWal {
	calls: Mutex<Vec<(&'static str, u64)>>,
}

impl WalFloorCheckpoint for RecordingWal {
	fn make_durable(&self, through: Lsn) -> Result<(), ValueError> {
		self.calls.lock().push(("make_durable", through.as_u64()));
		Ok(())
	}

	fn saved_through(&self, through: Lsn) -> Result<(), ValueError> {
		self.calls.lock().push(("saved_through", through.as_u64()));
		Ok(())
	}

	fn durable_head(&self) -> Result<Option<Lsn>, ValueError> {
		panic!("recording wal has no durable head; this fake must not reach the idle pass")
	}

	fn appended_head(&self) -> Result<Option<Lsn>, ValueError> {
		panic!("not used by single")
	}
}

#[test]
fn a_flush_that_cannot_persist_never_moves_the_commit_log_floor() {
	let wal = Arc::new(RecordingWal {
		calls: Mutex::new(Vec::new()),
	});
	let (store, _guard) = memory_with_persistent_sqlite(Arc::clone(&wal) as Arc<dyn WalFloorCheckpoint>);

	store.commit_logged(
		CowVec::new(vec![Delta::Set {
			key: key("counter"),
			bytes: EncodedBytes(CowVec::new(b"7".to_vec())),
			pre: SetPre::Unknown,
		}]),
		Lsn::new(4),
	)
	.unwrap();

	store.persistent().expect("persistent tier configured").shutdown().unwrap();

	panic::catch_unwind(panic::AssertUnwindSafe(|| store.flush_pending_blocking()))
		.expect_err("a flush that cannot persist must stop");
	assert_eq!(
		*wal.calls.lock(),
		vec![("make_durable", 4)],
		"the log must be made durable but its log floor must stay put while sqlite has not saved lsn 4"
	);
}

struct DurableHeadWal {
	durable_head: Lsn,
	racer: Mutex<Option<StandardSingleStore>>,
	racing: Mutex<Vec<SingleCommitGuard>>,
	saved: Mutex<Vec<u64>>,
}

impl DurableHeadWal {
	fn at(head: u64) -> Arc<Self> {
		Arc::new(Self {
			durable_head: Lsn::new(head),
			racer: Mutex::new(None),
			racing: Mutex::new(Vec::new()),
			saved: Mutex::new(Vec::new()),
		})
	}
}

impl WalFloorCheckpoint for DurableHeadWal {
	fn make_durable(&self, _through: Lsn) -> Result<(), ValueError> {
		Ok(())
	}

	fn saved_through(&self, through: Lsn) -> Result<(), ValueError> {
		self.saved.lock().push(through.as_u64());
		Ok(())
	}

	fn durable_head(&self) -> Result<Option<Lsn>, ValueError> {
		match self.racer.lock().as_ref() {
			Some(store) => {
				self.racing.lock().push(store.begin_commit());
				Ok(Some(Lsn::new(self.durable_head.as_u64() + 1)))
			}
			None => Ok(Some(self.durable_head)),
		}
	}

	fn appended_head(&self) -> Result<Option<Lsn>, ValueError> {
		panic!("not used by single")
	}
}

#[test]
fn a_held_commit_guard_keeps_a_quiet_flush_from_advancing() {
	let wal = DurableHeadWal::at(7);
	let (store, _guard) = memory_with_persistent_sqlite(Arc::clone(&wal) as Arc<dyn WalFloorCheckpoint>);

	let _held = store.begin_commit();
	assert!(store.flush_pending_blocking());

	assert!(
		wal.saved.lock().is_empty(),
		"a quiet flush must not move the single log floor while a commit is in flight, otherwise gc drops a \
		 record the store never saved"
	);
}

#[test]
fn the_durable_head_is_read_before_the_in_flight_check() {
	let wal = DurableHeadWal::at(7);
	let (store, _guard) = memory_with_persistent_sqlite(Arc::clone(&wal) as Arc<dyn WalFloorCheckpoint>);
	*wal.racer.lock() = Some(store.clone());

	assert!(store.flush_pending_blocking());

	assert!(
		wal.saved.lock().is_empty(),
		"the commit that started while the head was read must keep the log floor put, otherwise the log floor \
		 passes lsn 8 before the store holds it"
	);
}

#[test]
fn a_dropped_guard_lets_the_next_quiet_flush_advance() {
	let wal = DurableHeadWal::at(7);
	let (store, _guard) = memory_with_persistent_sqlite(Arc::clone(&wal) as Arc<dyn WalFloorCheckpoint>);

	let held = store.begin_commit();
	assert!(store.flush_pending_blocking());
	assert!(wal.saved.lock().is_empty(), "the held guard must keep the log floor put");

	drop(held);
	assert!(store.flush_pending_blocking());

	assert_eq!(
		*wal.saved.lock(),
		vec![7],
		"once the commit finished, a quiet flush must move the single log floor to the log head"
	);
}

#[test]
fn flush_pending_blocking_reports_whether_the_batch_became_durable() {
	let (mut store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));

	let k = key("intern");
	SingleVersionCommit::commit(
		&mut store,
		CowVec::new(vec![Delta::Set {
			key: k.clone(),
			bytes: EncodedBytes(CowVec::new(b"1".to_vec())),
			pre: SetPre::Unknown,
		}]),
	)
	.unwrap();
	assert!(store.flush_pending_blocking(), "a healthy persistent tier must report a completed flush");
	assert!(store.dirty.lock().is_empty(), "the reported success must mean the batch left the dirty map");
}

fn probes(store: &StandardSingleStore) -> (u64, u64) {
	let m = store.persistent_probe_metrics().expect("persistent tier configured");
	(m.persistent_probes.as_u64(), m.persistent_absent.as_u64())
}

fn seed_persistent(store: &StandardSingleStore, k: &TaggedKey, value: &str) {
	store.persistent()
		.expect("persistent tier configured")
		.set(vec![(k.encode(), Some(CowVec::new(value.as_bytes().to_vec())))])
		.unwrap();
}

#[test]
fn a_read_the_commit_buffer_answers_never_counts_a_persistent_probe() {
	let (mut store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));

	let present = key("buffered");
	SingleVersionCommit::commit(
		&mut store,
		CowVec::new(vec![Delta::Set {
			key: present.clone(),
			bytes: EncodedBytes(CowVec::new(b"7".to_vec())),
			pre: SetPre::Unknown,
		}]),
	)
	.unwrap();
	let removed = key("buffered-tombstone");
	SingleVersionCommit::commit(&mut store, CowVec::new(vec![Delta::remove_silent(removed.clone())])).unwrap();

	let before = probes(&store);
	assert!(SingleVersionGet::get(&store, &system_ctx(), &[present.encode()]).unwrap().pop().flatten().is_some());
	assert!(SingleVersionGet::get(&store, &system_ctx(), &[removed.encode()]).unwrap().pop().flatten().is_none());

	assert_eq!(
		probes(&store),
		before,
		"the commit buffer answered every one of these reads, including the tombstone. Counting 			 them as persistent probes inflates the denominator with lookups no filter could ever 			 have skipped, so the measured absent rate reads lower than the real ceiling"
	);
}

#[test]
fn a_persistent_read_that_finds_a_row_counts_a_probe_but_no_absence() {
	let (store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));

	let k = key("resident");
	seed_persistent(&store, &k, "9");

	let before = probes(&store);
	assert!(SingleVersionGet::get(&store, &system_ctx(), &[k.encode()]).unwrap().pop().flatten().is_some());
	assert_eq!(
		probes(&store),
		(before.0 + 1, before.1),
		"a hit must raise the probe count and leave the absent count alone, otherwise the ratio 			 claims a filter could skip reads that genuinely returned data"
	);
}

#[test]
fn a_persistent_read_that_finds_nothing_counts_a_probe_and_an_absence() {
	let (store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));

	let k = key("never-written");

	let before = probes(&store);
	assert!(SingleVersionGet::get(&store, &system_ctx(), &[k.encode()]).unwrap().pop().flatten().is_none());
	assert_eq!(
		probes(&store),
		(before.0 + 1, before.1 + 1),
		"an absent point read must raise both counts, otherwise the ceiling on what a filter 			 could save measures as zero and the decision is made on a number that cannot move"
	);
}

#[test]
fn a_store_without_a_persistent_tier_reports_no_probe_metrics() {
	let store = StandardSingleStore::testing_memory();
	assert!(SingleVersionGet::get(&store, &system_ctx(), &[key("anything").encode()])
		.unwrap()
		.pop()
		.flatten()
		.is_none());
	assert!(store.persistent_probe_metrics().is_none());
}

fn write_value(store: &mut StandardSingleStore, k: &TaggedKey, value: &[u8]) {
	SingleVersionCommit::commit(
		store,
		CowVec::new(vec![Delta::Set {
			key: k.clone(),
			bytes: EncodedBytes(CowVec::new(value.to_vec())),
			pre: SetPre::Unknown,
		}]),
	)
	.unwrap();
}

fn remove_key(store: &mut StandardSingleStore, k: &TaggedKey) {
	SingleVersionCommit::commit(
		store,
		CowVec::new(vec![Delta::Remove {
			key: k.clone(),
			announce: RemoveAnnounce::Silent,
		}]),
	)
	.unwrap();
}

fn numbered(index: usize) -> TaggedKey {
	key(&format!("{index:06}"))
}

fn assert_scans_match(store: &StandardSingleStore, model: &BTreeMap<EncodedKey, Vec<u8>>, stage: &str) {
	for batch_size in [0u64, 1, 2, 10, 63, 64, 65, 500, 4096, 100_000] {
		let wanted = batch_size as usize;
		let forward = SingleVersionRange::range_batch(store, &system_ctx(), EncodedKeyRange::all(), batch_size)
			.unwrap();
		let expected: Vec<(&EncodedKey, &Vec<u8>)> = model.iter().take(wanted).collect();
		let actual: Vec<(&EncodedKey, Vec<u8>)> =
			forward.items.iter().map(|row| (&row.key, row.bytes.as_ref().to_vec())).collect();
		assert_eq!(actual.len(), expected.len(), "{stage}: forward size at batch {batch_size}");
		for (actual, expected) in actual.iter().zip(&expected) {
			assert_eq!((actual.0, &actual.1), *expected, "{stage}: forward row at batch {batch_size}");
		}
		assert_eq!(forward.has_more, expected.len() >= wanted, "{stage}: forward has_more at {batch_size}");

		let reverse = SingleVersionRangeRev::range_rev_batch(
			store,
			&system_ctx(),
			EncodedKeyRange::all(),
			batch_size,
		)
		.unwrap();
		let expected: Vec<(&EncodedKey, &Vec<u8>)> = model.iter().rev().take(wanted).collect();
		let actual: Vec<(&EncodedKey, Vec<u8>)> =
			reverse.items.iter().map(|row| (&row.key, row.bytes.as_ref().to_vec())).collect();
		assert_eq!(actual.len(), expected.len(), "{stage}: reverse size at batch {batch_size}");
		for (actual, expected) in actual.iter().zip(&expected) {
			assert_eq!((actual.0, &actual.1), *expected, "{stage}: reverse row at batch {batch_size}");
		}
		assert_eq!(reverse.has_more, expected.len() >= wanted, "{stage}: reverse has_more at {batch_size}");
	}
}

#[test]
fn a_stopped_scan_returns_what_a_full_merge_of_both_tiers_would() {
	let (mut store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));
	let mut model = BTreeMap::new();
	for index in 0..600 {
		let k = numbered(index);
		write_value(&mut store, &k, b"old");
		model.insert(k.encode(), b"old".to_vec());
	}
	assert!(store.flush_pending_blocking());
	assert_scans_match(&store, &model, "all persisted");

	for index in (0..600).step_by(3) {
		let k = numbered(index);
		remove_key(&mut store, &k);
		model.remove(&k.encode());
	}
	for index in (0..600).step_by(5) {
		let k = numbered(index);
		write_value(&mut store, &k, b"new");
		model.insert(k.encode(), b"new".to_vec());
	}
	for index in 600..650 {
		let k = numbered(index);
		write_value(&mut store, &k, b"fresh");
		model.insert(k.encode(), b"fresh".to_vec());
	}
	assert_scans_match(&store, &model, "unflushed buffer over persisted rows");

	assert!(store.flush_pending_blocking());
	assert_scans_match(&store, &model, "flushed");
}

#[test]
fn a_small_scan_reads_a_bounded_part_of_a_deep_range() {
	let mut memory = StandardSingleStore::testing_memory();
	let (mut tiered, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));
	for index in 0..5_000 {
		write_value(&mut memory, &numbered(index), b"v");
		write_value(&mut tiered, &numbered(index), b"v");
	}
	assert!(tiered.flush_pending_blocking());
	let all = EncodedKeyRange::all();
	for direction in [Direction::Forward, Direction::Reverse] {
		let read = memory.merge_tiers(&system_ctx(), &all, 10, direction).unwrap().len() as u64;
		assert!(read <= ScanPage::MIN.keys(), "a memory scan for 10 read {read} keys");
		let read = tiered.merge_tiers(&system_ctx(), &all, 10, direction).unwrap().len() as u64;
		assert!(read <= ScanPage::MIN.keys() * 2, "a tiered scan for 10 read {read} keys");
	}
}

#[test]
fn claimed_keys_do_not_slow_a_later_scan_once_flushed() {
	let (mut store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));
	for index in 0..5_000 {
		write_value(&mut store, &numbered(index), b"v");
	}
	assert!(store.flush_pending_blocking());
	let all = EncodedKeyRange::all();
	let first = SingleVersionRangeRev::range_rev_batch(&store, &system_ctx(), all.clone(), 5_000).unwrap();
	for row in &first.items[..4_000] {
		SingleVersionCommit::commit(
			&mut store,
			CowVec::new(vec![Delta::Remove {
				key: TaggedKey::decode(&row.key).unwrap(),
				announce: RemoveAnnounce::Silent,
			}]),
		)
		.unwrap();
	}
	assert!(store.flush_pending_blocking());

	let read = store.merge_tiers(&system_ctx(), &all, 10, Direction::Reverse).unwrap().len() as u64;
	assert!(read <= ScanPage::MIN.keys() * 2, "a scan after a flush walked {read} keys, so tombstones survived");
	let (resident, _) = store.commit.as_ref().unwrap().memory_usage();
	assert_eq!(resident, 0, "flushed rows must leave the commit buffer");
}

#[test]
fn a_flush_never_loses_a_delete_or_a_later_write() {
	let (mut store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));
	let gone = key("gone");
	let back = key("back");
	write_value(&mut store, &gone, b"1");
	write_value(&mut store, &back, b"1");
	assert!(store.flush_pending_blocking());

	remove_key(&mut store, &gone);
	remove_key(&mut store, &back);
	assert!(store.flush_pending_blocking());
	write_value(&mut store, &back, b"2");

	let read = |store: &StandardSingleStore, k: &TaggedKey| {
		SingleVersionGet::get(store, &system_ctx(), &[k.encode()]).unwrap().pop().flatten()
	};
	assert!(read(&store, &gone).is_none(), "a flushed delete must stay deleted");
	assert_eq!(read(&store, &back).unwrap().bytes.as_ref(), b"2", "a rewrite after the delete must win");
	assert!(store.flush_pending_blocking());
	assert!(read(&store, &gone).is_none(), "a second flush must not bring the row back");
	assert_eq!(read(&store, &back).unwrap().bytes.as_ref(), b"2", "the rewrite must survive its own flush");
	let persistent = store.persistent.as_ref().unwrap();
	assert_eq!(
		persistent.get_with_tombstone(&system_ctx(), &[gone.encode().as_ref()]).unwrap().remove(0),
		None,
		"a delete must remove the row, otherwise every scan keeps walking it"
	);
}

#[test]
fn a_memory_store_keeps_no_tombstone() {
	let mut store = StandardSingleStore::testing_memory();
	let k = key("once");
	write_value(&mut store, &k, b"1");
	remove_key(&mut store, &k);
	assert_eq!(store.commit.as_ref().unwrap().memory_usage().0, 0);
	assert!(SingleVersionGet::get(&store, &system_ctx(), &[k.encode()]).unwrap().pop().flatten().is_none());
}

#[test]
fn a_scan_racing_flushes_never_returns_a_key_removed_before_it_began() {
	let (mut store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));
	for index in 0..KEYS {
		write_value(&mut store, &numbered(index), b"v");
	}
	assert!(store.flush_pending_blocking());
	let ordered =
		SingleVersionRangeRev::range_rev_batch(&store, &system_ctx(), EncodedKeyRange::all(), KEYS as u64)
			.unwrap();
	let keys: Vec<EncodedKey> = ordered.items.iter().map(|row| row.key.clone()).collect();

	let removed = AtomicUsize::new(0);
	thread::scope(|threads| {
		let mut writer = store.clone();
		let (removed, keys) = (&removed, &keys);
		threads.spawn(move || {
			for (index, encoded) in keys.iter().enumerate() {
				remove_key(&mut writer, &TaggedKey::decode(encoded).unwrap());
				removed.store(index + 1, Ordering::SeqCst);
				if index % 7 == 0 {
					assert!(writer.flush_pending_blocking());
				}
			}
		});
		while removed.load(Ordering::SeqCst) < KEYS {
			let removed_before = removed.load(Ordering::SeqCst);
			let batch = SingleVersionRangeRev::range_rev_batch(
				&store,
				&system_ctx(),
				EncodedKeyRange::all(),
				16,
			)
			.unwrap();
			for row in &batch.items {
				let index = keys.binary_search_by(|key| row.key.cmp(key)).unwrap();
				assert!(
					index >= removed_before,
					"key {index} came back after {removed_before} were removed"
				);
			}
		}
	});
}

#[test]
fn a_stopped_scan_finds_rows_that_only_the_persistent_tier_holds() {
	let (mut store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));
	let mut model = BTreeMap::new();
	let persisted: Vec<(EncodedKey, Option<CowVec<u8>>)> = (0..400)
		.map(|index| {
			model.insert(numbered(index).encode(), b"disk".to_vec());
			(numbered(index).encode(), Some(CowVec::new(b"disk".to_vec())))
		})
		.collect();
	store.persistent.as_ref().unwrap().persist(persisted, None).unwrap();
	for index in 200..600 {
		let k = numbered(index);
		write_value(&mut store, &k, b"buffer");
		model.insert(k.encode(), b"buffer".to_vec());
	}
	for index in (0..10).chain(590..600) {
		let k = numbered(index);
		remove_key(&mut store, &k);
		model.remove(&k.encode());
	}
	assert_scans_match(&store, &model, "disk rows under a partial buffer");

	assert!(store.flush_pending_blocking());
	assert_scans_match(&store, &model, "disk rows after a flush");
}

#[test]
fn a_flushed_live_row_leaves_the_commit_buffer_and_still_reads_back() {
	let (mut store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));
	for index in 0..1_000 {
		write_value(&mut store, &numbered(index), b"v");
	}
	assert_eq!(store.commit.as_ref().unwrap().memory_usage().0, 1_000);
	assert!(store.flush_pending_blocking());

	assert_eq!(
		store.commit.as_ref().unwrap().memory_usage().0,
		0,
		"flushed live rows must leave the commit buffer"
	);
	for index in 0..1_000 {
		let row = SingleVersionGet::get(&store, &system_ctx(), &[numbered(index).encode()])
			.unwrap()
			.pop()
			.flatten();
		assert_eq!(row.unwrap().bytes.as_ref(), b"v", "row {index} must read back from the persistent tier");
	}
}

#[test]
fn an_unflushed_write_stays_in_the_commit_buffer_across_a_flush_of_other_keys() {
	let (mut store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));
	let k = key("rewritten");
	write_value(&mut store, &k, b"1");
	assert!(store.flush_pending_blocking());
	write_value(&mut store, &k, b"2");

	let before = probes(&store);
	let row = SingleVersionGet::get(&store, &system_ctx(), &[k.encode()]).unwrap().pop().flatten();
	assert_eq!(row.unwrap().bytes.as_ref(), b"2");
	assert_eq!(probes(&store), before, "the unflushed rewrite must be answered by the commit buffer");
}

#[test]
fn a_read_racing_flushes_never_sees_an_older_value_of_a_rewritten_key() {
	let (store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));
	let k = key("counter");
	let written = AtomicUsize::new(0);
	const WRITES: usize = 20_000;
	thread::scope(|threads| {
		let mut writer = store.clone();
		let flusher = store.clone();
		let (written, k) = (&written, &k);
		threads.spawn(move || {
			for value in 1..=WRITES {
				write_value(&mut writer, k, &(value as u64).to_be_bytes());
				written.store(value, Ordering::SeqCst);
			}
		});
		threads.spawn(move || {
			while written.load(Ordering::SeqCst) < WRITES {
				assert!(flusher.flush_pending_blocking());
			}
		});
		while written.load(Ordering::SeqCst) < WRITES {
			let floor = written.load(Ordering::SeqCst);
			if floor == 0 {
				continue;
			}
			let row = SingleVersionGet::get(&store, &system_ctx(), &[k.encode()]).unwrap().pop().flatten();
			let seen = u64::from_be_bytes(row.unwrap().bytes.as_ref().try_into().unwrap()) as usize;
			assert!(seen >= floor, "read value {seen} after value {floor} was already written");
		}
	});
}

#[test]
fn a_scan_racing_flushes_never_misses_a_row_written_before_it_began() {
	let (store, _guard) = memory_with_persistent_sqlite(Arc::new(NoWal));
	let written = AtomicUsize::new(0);
	thread::scope(|threads| {
		let mut writer = store.clone();
		let written = &written;
		threads.spawn(move || {
			for index in 0..KEYS {
				write_value(&mut writer, &numbered(index), b"v");
				written.store(index + 1, Ordering::SeqCst);
				if index % 7 == 0 {
					assert!(writer.flush_pending_blocking());
				}
			}
		});
		while written.load(Ordering::SeqCst) < KEYS {
			let written_before = written.load(Ordering::SeqCst);
			let batch = SingleVersionRange::range_batch(
				&store,
				&system_ctx(),
				EncodedKeyRange::all(),
				KEYS as u64,
			)
			.unwrap();
			assert!(
				batch.items.len() >= written_before,
				"scan returned {} rows after {written_before} were written",
				batch.items.len()
			);
			let distinct: BTreeMap<&EncodedKey, ()> =
				batch.items.iter().map(|row| (&row.key, ())).collect();
			assert_eq!(distinct.len(), batch.items.len(), "a scan must return each row exactly once");
		}
	});
}

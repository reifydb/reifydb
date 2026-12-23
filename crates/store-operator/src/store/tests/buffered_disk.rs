// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	num::NonZeroU64,
	sync::{Arc, Barrier},
	thread::spawn,
};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	interface::{catalog::flow::OperatorId, store::RowLimit},
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId, range::keyspace_range},
};
use reifydb_runtime::{actor::system::ActorSystem, context::clock::Clock};
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_testing::keyspace::state_key;
use reifydb_value::{byte_size::ByteSize, util::hash::Hash128, value::duration::Duration};
use reifydb_wal::lsn::Lsn;

use crate::{
	api::{Flush, StateRead, StateWrite},
	config::{BufferLimits, BufferedDiskConfig, BufferedDiskWiring, OperatorPersistentConfig},
	flush::FlushProbe,
	hooks::{Continue, FlushHooks},
	persistent::{Fetch, PersistentTier},
	store::buffered_disk::BufferedDiskOperatorStore,
	types::{BufferedState, OperatorWrite},
};

const OP: OperatorId = OperatorId(11);
const KEYSPACE: KeyspaceId = KeyspaceId::JOIN_LEFT;
const INTERVAL: Duration = Duration::from_seconds_const(300);

pub(crate) fn buffered_disk(
	buffer: BufferLimits,
	hooks: FlushProbe,
	persistent: impl FnOnce(PersistentTier) -> OperatorPersistentConfig,
) -> (BufferedDiskOperatorStore, SqliteTempPathGuard) {
	let actor_system = ActorSystem::testing(Clock::testing());
	let (tier, guard) = PersistentTier::sqlite_in_memory();
	let store = BufferedDiskOperatorStore::new(
		BufferedDiskConfig {
			buffer,
			flush_interval: INTERVAL,
			..BufferedDiskConfig::default()
		},
		BufferedDiskWiring {
			persistent: persistent(tier),
			spawner: actor_system.spawner(),
			hooks,
		},
	);
	(store, guard)
}

fn plain() -> (BufferedDiskOperatorStore, SqliteTempPathGuard) {
	buffered_disk(BufferLimits::default(), FlushProbe::Off, OperatorPersistentConfig::opened)
}

pub(crate) fn key(seed: u64) -> EncodedKey {
	state_key(GroupId::hashed(Hash128(3)), KEYSPACE, seed)
}

pub(crate) fn state(seed: u64) -> GroupStateKey {
	GroupStateKey::bound_unchecked(key(seed))
}

pub(crate) fn row(body: &str) -> EncodedPodRow {
	EncodedPodRow::new(body.as_bytes())
}

pub(crate) fn insert(operator: OperatorId, seed: u64, body: &str) -> OperatorWrite {
	OperatorWrite::Insert {
		operator,
		key: state(seed),
		post: row(body),
	}
}

fn replace(seed: u64, body: &str) -> OperatorWrite {
	OperatorWrite::Replace {
		operator: OP,
		key: state(seed),
		post: row(body),
	}
}

pub(crate) fn remove(operator: OperatorId, seed: u64) -> OperatorWrite {
	OperatorWrite::Remove {
		operator,
		key: state(seed),
	}
}

fn write(store: &BufferedDiskOperatorStore, writes: &[OperatorWrite]) {
	store.apply_batch_with_checkpoints(writes, &[], &[], &[], None).expect("the buffered write lands");
}

fn on_disk(store: &BufferedDiskOperatorStore, seed: u64) -> Option<EncodedPodRow> {
	store.persistent.get(OP, &[state(seed)]).expect("the sqlite point read answers").pop().flatten()
}

fn buffered(store: &BufferedDiskOperatorStore, seed: u64) -> BufferedState {
	store.buffer.lookup(OP, &[&key(seed)]).pop().expect("one answer per key")
}

#[test]
fn the_buffer_is_empty_after_a_flush_settles_and_reads_come_from_sqlite() {
	// A settled row must leave memory, otherwise every flushed row is held twice and the sqlite read goes untested.
	let (store, _guard) = plain();
	write(&store, &[insert(OP, 1, "one"), insert(OP, 2, "two")]);

	store.flush_all();

	assert_eq!(buffered(&store, 1), BufferedState::Absent, "a settled row must leave the buffer");
	assert_eq!(buffered(&store, 2), BufferedState::Absent, "a settled row must leave the buffer");
	assert_eq!(store.buffer.bytes(), ByteSize::ZERO, "the buffer still counts bytes for flushed rows");
	assert_eq!(on_disk(&store, 1), Some(row("one")));
	let read = store.state_get(OP, &[state(1), state(2)]).expect("the point read answers");
	assert_eq!(read, vec![Some(row("one")), Some(row("two"))], "a flushed row must read back through sqlite");
}

#[test]
fn removing_a_flushed_row_deletes_it_in_sqlite_and_leaves_nothing_in_memory() {
	// A remove of a flushed row must reach sqlite as a delete and then leave memory, otherwise the row returns or
	// leaks.
	let (store, _guard) = plain();
	write(&store, &[insert(OP, 1, "one")]);
	store.flush_all();

	write(&store, &[remove(OP, 1)]);
	assert_eq!(buffered(&store, 1), BufferedState::Tombstone, "the remove must shadow the sqlite row");
	assert_eq!(store.state_get(OP, &[state(1)]).unwrap(), vec![None], "a buffered remove must hide the row");

	store.flush_all();

	assert_eq!(on_disk(&store, 1), None, "the remove never reached sqlite, so the row comes back");
	assert_eq!(buffered(&store, 1), BufferedState::Absent, "the flushed remove stayed in memory");
	assert_eq!(store.buffer.bytes(), ByteSize::ZERO);
	assert_eq!(store.state_get(OP, &[state(1)]).unwrap(), vec![None]);
}

#[test]
fn an_insert_removed_before_any_flush_never_reaches_sqlite() {
	// A remove of a never-flushed row must erase it, otherwise the flush writes a delete for a key sqlite never
	// held.
	let (store, _guard) = plain();
	write(&store, &[insert(OP, 1, "one")]);
	write(&store, &[remove(OP, 1)]);

	assert_eq!(buffered(&store, 1), BufferedState::Absent, "a remove of a fresh row must erase it");
	assert_eq!(store.buffer.bytes(), ByteSize::ZERO);
}

#[test]
fn a_reinsert_over_a_buffered_remove_still_deletes_the_sqlite_row_when_removed_again() {
	// An insert over a buffered remove must stay a set, otherwise the next remove erases it and the sqlite row
	// returns.
	let (store, _guard) = plain();
	write(&store, &[insert(OP, 1, "one")]);
	store.flush_all();
	write(&store, &[remove(OP, 1)]);
	write(&store, &[insert(OP, 1, "again")]);
	write(&store, &[remove(OP, 1)]);

	store.flush_all();

	assert_eq!(on_disk(&store, 1), None, "the old sqlite row came back after remove, insert, remove");
	assert_eq!(store.state_get(OP, &[state(1)]).unwrap(), vec![None]);
}

struct WriteDuringApply {
	reached: Arc<Barrier>,
	resume: Arc<Barrier>,
}

impl FlushHooks for WriteDuringApply {
	fn on_apply(&self, _through: Option<Lsn>) -> Continue {
		self.reached.wait();
		self.resume.wait();
		Continue::Yes
	}
}

#[test]
fn a_write_landing_while_a_flush_persists_survives_the_settle() {
	// Settle must drop only what it froze, and a remove of an in-flight row must stay a delete, never erase the
	// frozen copy.
	let reached = Arc::new(Barrier::new(2));
	let resume = Arc::new(Barrier::new(2));
	let hooks = FlushProbe::Testing(Arc::new(WriteDuringApply {
		reached: Arc::clone(&reached),
		resume: Arc::clone(&resume),
	}));
	let (store, _guard) = buffered_disk(BufferLimits::default(), hooks, OperatorPersistentConfig::opened);
	write(&store, &[insert(OP, 1, "one"), insert(OP, 2, "two")]);

	let flusher = {
		let store = store.clone();
		spawn(move || store.flush_once())
	};
	reached.wait();
	write(&store, &[replace(1, "newer"), remove(OP, 2), insert(OP, 3, "three")]);
	resume.wait();
	flusher.join().expect("the first flush completes");

	assert_eq!(buffered(&store, 1), BufferedState::Row(row("newer")), "settle wiped a write it never froze");
	assert_eq!(buffered(&store, 2), BufferedState::Tombstone, "a remove of an in-flight row must stay a delete");
	assert_eq!(buffered(&store, 3), BufferedState::Row(row("three")));
	assert_eq!(on_disk(&store, 2), Some(row("two")), "the frozen copy must land as it was frozen");

	let after = store.state_get(OP, &[state(1), state(2), state(3)]).unwrap();
	assert_eq!(after, vec![Some(row("newer")), None, Some(row("three"))]);

	let second = {
		let store = store.clone();
		spawn(move || store.flush_once())
	};
	reached.wait();
	resume.wait();
	second.join().expect("the second flush completes");

	assert_eq!(on_disk(&store, 1), Some(row("newer")));
	assert_eq!(on_disk(&store, 2), None, "the remove written during the first flush never reached sqlite");
	assert_eq!(on_disk(&store, 3), Some(row("three")));
	assert_eq!(store.buffer.bytes(), ByteSize::ZERO);
}

#[test]
fn the_dirty_and_buffer_counters_hold_exactly_the_write_that_raced_the_flush() {
	// The freeze must move the frozen bytes out of the counters, otherwise the flusher keeps firing or never fires.
	let reached = Arc::new(Barrier::new(2));
	let resume = Arc::new(Barrier::new(2));
	let hooks = FlushProbe::Testing(Arc::new(WriteDuringApply {
		reached: Arc::clone(&reached),
		resume: Arc::clone(&resume),
	}));
	let (store, _guard) = buffered_disk(BufferLimits::default(), hooks, OperatorPersistentConfig::opened);
	write(&store, &[insert(OP, 1, "one"), insert(OP, 2, "two")]);
	let raced = ByteSize::from_bytes((key(3).len() + "three".len()) as u64);

	let flusher = {
		let store = store.clone();
		spawn(move || store.flush_once())
	};
	reached.wait();
	write(&store, &[insert(OP, 3, "three")]);
	resume.wait();
	flusher.join().expect("the first flush completes");

	assert_eq!(store.buffer.dirty(), (raced, 1), "only the raced write may stay dirty after the flush");
	assert_eq!(store.buffer.bytes(), raced, "settle must release exactly the frozen bytes");

	let second = {
		let store = store.clone();
		spawn(move || store.flush_once())
	};
	reached.wait();
	resume.wait();
	second.join().expect("the second flush completes");

	assert_eq!(store.buffer.dirty(), (ByteSize::ZERO, 0));
	assert_eq!(store.buffer.bytes(), ByteSize::ZERO);
	assert_eq!(on_disk(&store, 3), Some(row("three")));
}

struct ParkAtFreezeAndApply {
	reached: Arc<Barrier>,
	resume: Arc<Barrier>,
}

impl ParkAtFreezeAndApply {
	fn park(&self) -> Continue {
		self.reached.wait();
		self.resume.wait();
		Continue::Yes
	}
}

impl FlushHooks for ParkAtFreezeAndApply {
	fn on_freeze(&self) -> Continue {
		self.park()
	}

	fn on_apply(&self, _through: Option<Lsn>) -> Continue {
		self.park()
	}
}

fn reads(held: [Option<&str>; 3]) -> (Vec<Option<EncodedPodRow>>, Vec<bool>, Vec<EncodedPodRow>) {
	let got: Vec<Option<EncodedPodRow>> = held.iter().map(|body| body.map(row)).collect();
	(got.clone(), got.iter().map(Option::is_some).collect(), got.into_iter().flatten().collect())
}

fn every_read(store: &BufferedDiskOperatorStore) -> (Vec<Option<EncodedPodRow>>, Vec<bool>, Vec<EncodedPodRow>) {
	let range = || keyspace_range(OP, GroupId::hashed(Hash128(3)), KEYSPACE);
	let got = store.state_get(OP, &[state(1), state(2), state(3)]).expect("the point read answers");
	let probes = [(OP, state(1)), (OP, state(2)), (OP, state(3))];
	let exists = store.state_exists(&probes).expect("the probe answers");
	let paged: Vec<EncodedPodRow> = store
		.pages(range(), RowLimit::new(NonZeroU64::new(16).expect("a non-zero page")))
		.expect("the page answers")
		.items
		.into_iter()
		.map(|(_, row)| row)
		.collect();
	let mut backward: Vec<EncodedPodRow> =
		store.state_last_iter(range()).map(|item| item.expect("the backward read answers").1).collect();
	backward.reverse();
	assert_eq!(backward, paged, "the backward read must be the reverse of the forward page");
	(got, exists, paged)
}

#[test]
fn every_read_answers_the_newest_write_once_while_a_flush_is_frozen_applied_and_settled() {
	// Without the frozen rows staying readable until settle, a read in the window misses a row or serves an old.
	let reached = Arc::new(Barrier::new(2));
	let resume = Arc::new(Barrier::new(2));
	let hooks = FlushProbe::Testing(Arc::new(ParkAtFreezeAndApply {
		reached: Arc::clone(&reached),
		resume: Arc::clone(&resume),
	}));
	let (store, _guard) = buffered_disk(BufferLimits::default(), hooks, OperatorPersistentConfig::opened);
	let flush = |inside: &dyn Fn(usize)| {
		let flusher = {
			let store = store.clone();
			spawn(move || store.flush_once())
		};
		for stage in 0..2 {
			reached.wait();
			inside(stage);
			resume.wait();
		}
		flusher.join().expect("the flush completes");
	};
	write(&store, &[insert(OP, 1, "old"), insert(OP, 2, "two")]);
	flush(&|_| {});
	write(&store, &[replace(1, "new"), remove(OP, 2), insert(OP, 3, "three")]);
	let frozen = reads([Some("new"), None, Some("three")]);
	let raced = reads([Some("new"), Some("back"), None]);

	flush(&|stage| match stage {
		0 => {
			assert_eq!(on_disk(&store, 1), Some(row("old")), "the freeze stage runs before the apply");
			assert_eq!(every_read(&store), frozen, "frozen rows must answer over the older sqlite rows");
			write(&store, &[insert(OP, 2, "back"), remove(OP, 3)]);
			assert_eq!(every_read(&store), raced, "a write during the freeze must answer over frozen rows");
		}
		_ => {
			assert_eq!(on_disk(&store, 3), Some(row("three")), "the apply stage runs after the apply");
			assert_eq!(every_read(&store), raced, "an applied row must be served once and stay removed");
		}
	});

	assert_eq!(buffered(&store, 1), BufferedState::Absent, "the settle must release the frozen row");
	assert_eq!(every_read(&store), raced, "the settle must leave the raced writes over the applied rows");
	flush(&|_| {});
	assert_eq!((on_disk(&store, 2), on_disk(&store, 3)), (Some(row("back")), None));
	assert_eq!(every_read(&store), raced, "the second flush must leave the same rows readable from sqlite");
}

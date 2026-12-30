// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, Barrier};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{interface::store::RowLimit, wal::lsn::Lsn};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId, range::keyspace_range},
};
use reifydb_runtime::{
	actor::system::{ActorSystem, testing::TestingSystem},
	context::clock::Clock,
};
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_store_api::operator::{
	api::{Flush, StateRead, StateWrite},
	types::{BufferedState, OperatorWrite},
};
use reifydb_testing_core::keyspace::state_key;
use reifydb_value::{byte_size::ByteSize, util::hash::Hash128, value::duration::Duration};

use crate::{
	config::{BufferLimits, BufferedDiskConfig, BufferedDiskWiring, OperatorPersistentConfig},
	flush::FlushProbe,
	hooks::{Continue, FlushHooks},
	persistent::{Fetch, PersistentTier},
	store::buffered_disk::BufferedDiskOperatorStore,
};

mod os_threads;

const OP: OperatorId = OperatorId(11);
const KEYSPACE: KeyspaceId = KeyspaceId::JOIN_LEFT;
const INTERVAL: Duration = Duration::from_seconds_const(300);

pub(crate) fn buffered_disk(
	buffer: BufferLimits,
	hooks: FlushProbe,
	persistent: impl FnOnce(PersistentTier) -> OperatorPersistentConfig,
) -> (BufferedDiskOperatorStore, (TestingSystem, SqliteTempPathGuard)) {
	let system = ActorSystem::testing(Clock::testing());
	let (store, guard) = buffered_disk_on(&system, buffer, hooks, persistent);
	(store, (system, guard))
}

pub(crate) fn buffered_disk_on(
	system: &ActorSystem,
	buffer: BufferLimits,
	hooks: FlushProbe,
	persistent: impl FnOnce(PersistentTier) -> OperatorPersistentConfig,
) -> (BufferedDiskOperatorStore, SqliteTempPathGuard) {
	let (tier, guard) = PersistentTier::sqlite_in_memory();
	let store = BufferedDiskOperatorStore::new(
		BufferedDiskConfig {
			buffer,
			flush_interval: INTERVAL,
			..BufferedDiskConfig::default()
		},
		BufferedDiskWiring {
			persistent: persistent(tier),
			spawner: system.spawner(),
			hooks,
		},
	);
	(store, guard)
}

fn plain() -> (BufferedDiskOperatorStore, (TestingSystem, SqliteTempPathGuard)) {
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

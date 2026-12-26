// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::RangeInclusive, sync::Arc};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::interface::store::{MultiVersionCommit, WalCheckpoint};
use reifydb_model::{
	common::CommitVersion,
	delta::{Delta, SetPre},
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		id::buffer::QueueId,
	},
	key::queue::QueueDeduplicationKey,
	lifecycle::{floor::FlushFloor, progress::Progress, task::LifecycleTask},
};
use reifydb_store_multi::store::StandardMultiStore;
use reifydb_sub_lifecycle::store::pressure::FlushPressureTask;
use reifydb_value::{byte_size::ByteSize, error::ValueError, util::cowvec::CowVec, value::Value};

const EVERYTHING: CommitVersion = CommitVersion(u64::MAX);

struct NoWalCheckpoint;

impl WalCheckpoint for NoWalCheckpoint {
	fn make_durable(&self) -> Result<CommitVersion, ValueError> {
		// Must fit a sqlite INTEGER, otherwise the flush panics on its marker.
		Ok(CommitVersion(i64::MAX as u64))
	}

	fn saved_through(&self, _version: CommitVersion) -> Result<(), ValueError> {
		Ok(())
	}
}

struct Floor(CommitVersion);

impl FlushFloor for Floor {
	fn floor(&self) -> CommitVersion {
		self.0
	}
}

struct OneRowPerSlice;

impl GetConfig for OneRowPerSlice {
	fn get_config(&self, key: ConfigKey) -> Value {
		// One row per slice, otherwise a task that stops after its first slice would look finished.
		match key {
			ConfigKey::MultiFlushSliceBytes => Value::Uint64(1),
			other => panic!("the early flush must not read config key {other}"),
		}
	}

	fn get_config_at(&self, key: ConfigKey, _version: CommitVersion) -> Value {
		self.get_config(key)
	}
}

fn commit(store: &StandardMultiStore, versions: RangeInclusive<u64>) {
	for version in versions {
		let key = QueueDeduplicationKey::new(QueueId(1), format!("k{version:04}").into_bytes()).into();
		let delta = Delta::Set {
			key,
			bytes: EncodedBytes(CowVec::new(vec![7u8; 100])),
			pre: SetPre::Unknown,
		};
		MultiVersionCommit::commit(store, CowVec::new(vec![delta]), CommitVersion(version)).unwrap();
	}
}

fn buffered(store: &StandardMultiStore) -> ByteSize {
	store.flush_engine().expect("a persistent store has a flush engine").buffered_bytes()
}

fn task(store: &StandardMultiStore, limit: ByteSize) -> FlushPressureTask {
	store.set_wal_checkpoint(Arc::new(NoWalCheckpoint));
	FlushPressureTask::new(store.flush_engine().unwrap(), Arc::new(OneRowPerSlice), limit)
}

fn run(task: &mut FlushPressureTask) {
	while task.run_slice() == Progress::Yielded {}
}

#[test]
fn nothing_is_flushed_below_the_limit() {
	// An early flush below the limit brings back the small scattered flushes the long interval avoids.
	let (store, _guard) = StandardMultiStore::testing_memory_with_persistent_sqlite();
	store.set_flush_floor(Arc::new(Floor(EVERYTHING)));
	commit(&store, 1..=8);
	let before = buffered(&store);
	assert!(before > ByteSize::ZERO, "the commits must sit in the buffer");

	run(&mut task(&store, ByteSize::from_bytes(before.as_bytes() + 1)));

	assert_eq!(buffered(&store), before);
}

#[test]
fn at_the_limit_the_whole_buffer_is_flushed() {
	// Without this a long interval lets unflushed rows grow until the process runs out of memory.
	let (store, _guard) = StandardMultiStore::testing_memory_with_persistent_sqlite();
	store.set_flush_floor(Arc::new(Floor(EVERYTHING)));
	commit(&store, 1..=8);

	run(&mut task(&store, buffered(&store)));

	assert_eq!(buffered(&store), ByteSize::ZERO, "rows stayed in memory after the limit was reached");
}

#[test]
fn rows_a_reader_still_holds_back_do_not_cause_a_flush_every_second() {
	// Held rows keep the buffer above the limit; flushing on that alone would write tiny batches forever.
	let (store, _guard) = StandardMultiStore::testing_memory_with_persistent_sqlite();
	commit(&store, 1..=8);
	let limit = buffered(&store);
	store.set_flush_floor(Arc::new(Floor(CommitVersion(1))));
	let mut task = task(&store, limit);
	run(&mut task);
	let held = buffered(&store);
	assert!(held > ByteSize::ZERO && held < limit, "only the first row may leave: {held:?} of {limit:?}");

	store.set_flush_floor(Arc::new(Floor(EVERYTHING)));
	commit(&store, 9..=10);
	let grown = buffered(&store);
	assert!(grown > limit, "the buffer must be above the limit again");
	run(&mut task);
	assert_eq!(buffered(&store), grown, "the buffer grew by less than the limit since the last flush");

	commit(&store, 11..=20);
	run(&mut task);
	assert_eq!(buffered(&store), ByteSize::ZERO, "it grew by the limit, so it must be flushed");
}

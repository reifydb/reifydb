// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	panic::{AssertUnwindSafe, catch_unwind},
	sync::atomic::{AtomicBool, Ordering},
};

use reifydb_codec::log::{LogIndex, RecordKind, Term};
use reifydb_runtime::{
	context::clock::{Clock, MockClock},
	io::fs::{
		Pwrite,
		memory::{MemoryFs, SectorState},
		testing::{FileId, SyncOutcome, TestingFs, TestingHooks},
	},
};
use reifydb_value::{
	byte_size::ByteSize,
	value::{datetime::DateTime, duration::Duration},
};

use super::*;
use crate::partition::{Config, tests::drain};

const DIR: &str = "/log/p0";
const BASE: LogVersion = LogVersion::new(500);

fn record(offset: u64) -> Record {
	Record::new(
		LogVersion::new(BASE.as_u64() + offset),
		LogIndex::new(offset + 1),
		Term::new(1),
		DateTime::from_nanos(i64::try_from(1000 + offset).expect("test record timestamp fits in i64 nanos")),
		RecordKind::new(0),
		vec![0x10u8.wrapping_add(offset as u8); 40],
	)
}

fn detached() -> Writer<MemoryFs, Clock> {
	let fs = MemoryFs::new();
	fs.mkdir(Path::new("/log")).unwrap();
	let partition = Partition::create(
		fs.clone(),
		Clock::Mock(MockClock::from_millis(1_000)),
		Path::new(DIR),
		Config {
			segment_bytes: ByteSize::from_bytes(4096),
			segment_age: Duration::from_seconds_const(60),
			index_interval: ByteSize::from_bytes(64),
		},
		BASE,
		LogIndex::new(1),
	)
	.unwrap();
	Writer::detached(fs, partition)
}

#[test]
fn durable_through_never_passes_written_through() {
	let writer = detached();
	for offset in 0..8 {
		writer.commit(&record(offset)).unwrap();
		let (durable, written) = (writer.durable(), writer.written());
		assert!(durable <= written, "durable {durable:?} passed written {written:?}");
	}

	writer.flush().unwrap();

	assert_eq!(writer.durable(), writer.written());
}

#[test]
fn an_async_commit_never_blocks_on_the_flush() {
	let writer = detached();

	writer.commit(&record(0)).unwrap();

	assert_eq!(writer.written(), Some(BASE));
	assert_eq!(writer.durable(), None);
}

#[test]
fn a_version_at_or_below_the_head_is_refused() {
	let writer = detached();
	writer.commit(&record(3)).unwrap();

	let same = writer.commit(&record(3)).err().unwrap();
	let below = writer.commit(&record(1)).err().unwrap();

	assert!(matches!(same, StoreLogError::OutOfOrder { .. }), "{same:?}");
	assert!(matches!(below, StoreLogError::OutOfOrder { .. }), "{below:?}");
	assert_eq!(writer.written(), Some(LogVersion::new(BASE.as_u64() + 3)));
}

#[test]
fn a_refused_commit_leaves_nothing_behind() {
	let writer = detached();
	writer.commit(&record(3)).unwrap();
	writer.flush().unwrap();
	let before = writer.read(|partition| drain(partition).unwrap());

	writer.commit(&record(2)).err().unwrap();
	writer.flush().unwrap();

	assert_eq!(writer.read(|partition| drain(partition).unwrap()), before);
	assert_eq!(writer.durable(), Some(LogVersion::new(BASE.as_u64() + 3)));
}

#[test]
fn an_explicit_flush_advances_durable_through() {
	let writer = detached();
	writer.commit(&record(0)).unwrap();

	writer.flush().unwrap();

	assert_eq!(writer.durable(), Some(BASE));
}

#[test]
fn a_rebase_resets_durable_and_written_through_like_a_cut() {
	let writer = detached();
	writer.commit(&record(0)).unwrap();
	writer.flush().unwrap();
	assert_eq!(writer.durable(), Some(BASE));

	writer.rebase(LogIndex::new(20), Term::new(5)).unwrap();

	assert_eq!(writer.durable(), None);
	assert_eq!(writer.written(), None);
	assert_eq!(writer.read(|partition| partition.last_index()), Some(LogIndex::new(20)));
}

fn mounted() -> (MemoryFs, Writer<MemoryFs, Clock>) {
	let fs = MemoryFs::new();
	fs.mkdir(Path::new("/log")).unwrap();
	let partition = Partition::create(
		fs.clone(),
		Clock::Mock(MockClock::from_millis(1_000)),
		Path::new(DIR),
		Config {
			segment_bytes: ByteSize::from_bytes(4096),
			segment_age: Duration::from_seconds_const(60),
			index_interval: ByteSize::from_bytes(64),
		},
		BASE,
		LogIndex::new(1),
	)
	.unwrap();
	(fs.clone(), Writer::detached(fs, partition))
}

fn unsynced_sectors(fs: &MemoryFs, base: LogVersion) -> usize {
	let file = fs.open_mut(&Path::new(DIR).join(log_name(base))).unwrap();
	file.sector_states().iter().filter(|state| **state == SectorState::Dirty).count()
}

fn scribble(fs: &MemoryFs) {
	let file = fs.open_mut(&Path::new(DIR).join(log_name(BASE))).unwrap();
	file.pwrite(2048, &[0xEE]).unwrap();
	assert_eq!(unsynced_sectors(fs, BASE), 1);
}

#[test]
fn a_flush_with_nothing_written_since_the_last_one_never_touches_the_device() {
	let (fs, writer) = mounted();
	writer.commit(&record(0)).unwrap();
	writer.flush().unwrap();
	scribble(&fs);

	writer.flush().unwrap();

	assert_eq!(unsynced_sectors(&fs, BASE), 1);
	assert_eq!(writer.durable(), Some(BASE));
}

#[test]
fn the_first_flush_after_open_syncs_even_with_no_commit() {
	let (fs, writer) = mounted();
	scribble(&fs);

	writer.flush().unwrap();

	assert_eq!(unsynced_sectors(&fs, BASE), 0);
}

#[test]
fn a_flush_after_a_segment_roll_syncs_the_new_segment() {
	// A writer that kept the sealed segment's path syncs the wrong file and leaves the new one dirty.
	let (fs, writer) = mounted();
	let mut offset = 0;
	while writer.read(|partition| partition.base()) == BASE {
		writer.commit(&record(offset)).unwrap();
		offset += 1;
		assert!(offset < 1_000, "4 KiB segments never rolled");
	}
	writer.commit(&record(offset)).unwrap();
	let rolled = writer.read(|partition| partition.base());
	assert!(
		unsynced_sectors(&fs, rolled) > 0,
		"nothing was written to the new segment, so the flush proves nothing"
	);

	writer.flush().unwrap();

	assert_eq!(unsynced_sectors(&fs, rolled), 0, "the flush after a roll left the new segment unsynced");
}

#[test]
fn a_commit_after_a_flush_is_synced_by_the_next_flush() {
	let (fs, writer) = mounted();
	writer.commit(&record(0)).unwrap();
	writer.flush().unwrap();

	writer.commit(&record(1)).unwrap();
	assert!(unsynced_sectors(&fs, BASE) > 0);
	writer.flush().unwrap();

	assert_eq!(unsynced_sectors(&fs, BASE), 0);
	assert_eq!(writer.durable(), Some(LogVersion::new(BASE.as_u64() + 1)));
}

#[test]
fn a_flush_after_a_truncate_syncs_although_the_watermarks_are_equal() {
	let (fs, writer) = mounted();
	for offset in 0..3 {
		writer.commit(&record(offset)).unwrap();
	}
	writer.flush().unwrap();
	writer.truncate_from(LogIndex::new(3)).unwrap();
	assert_eq!(writer.durable(), writer.written());
	scribble(&fs);

	writer.flush().unwrap();

	assert_eq!(unsynced_sectors(&fs, BASE), 0);
}

struct SyncDiesWhenArmed(AtomicBool);

impl TestingHooks for SyncDiesWhenArmed {
	fn on_sync(&self, _file: FileId) -> SyncOutcome {
		if self.0.swap(false, Ordering::SeqCst) {
			panic!("the sync died before it returned");
		}
		SyncOutcome::Honest
	}
}

#[test]
fn a_sync_that_never_finishes_leaves_the_writer_unsynced() {
	let hooks = Arc::new(SyncDiesWhenArmed(AtomicBool::new(false)));
	let fs = TestingFs::new(MemoryFs::new(), hooks.clone());
	fs.mkdir(Path::new("/log")).unwrap();
	let partition = Partition::create(
		fs.clone(),
		Clock::Mock(MockClock::from_millis(1_000)),
		Path::new(DIR),
		Config {
			segment_bytes: ByteSize::from_bytes(4096),
			segment_age: Duration::from_seconds_const(60),
			index_interval: ByteSize::from_bytes(64),
		},
		BASE,
		LogIndex::new(1),
	)
	.unwrap();
	let writer = Writer::detached(fs.clone(), partition);
	writer.commit(&record(0)).unwrap();
	hooks.0.store(true, Ordering::SeqCst);
	assert!(catch_unwind(AssertUnwindSafe(|| writer.flush())).is_err());
	assert_eq!(writer.durable(), None);
	let before = fs.calls();

	writer.flush().unwrap();

	assert!(fs.calls() > before, "the flush after a dead sync never reached the device");
	assert_eq!(writer.durable(), Some(BASE));
}

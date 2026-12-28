// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::log::{LogIndex, RecordKind, Term};
use reifydb_runtime::{
	context::clock::{Clock, MockClock},
	io::fs::{Mkdir, OpenMut, Pwrite, memory::MemoryFs},
};
use reifydb_value::{
	byte_size::ByteSize,
	value::{datetime::DateTime, duration::Duration},
};

use super::*;
use crate::partition::{Config, Partition, sync, tests::drop_compacted};

const DIR: &str = "/log/p0";
const BASE: LogVersion = LogVersion::new(500);

fn config() -> Config {
	Config {
		segment_bytes: ByteSize::from_bytes(4096),
		segment_age: Duration::from_seconds_const(60),
		index_interval: ByteSize::from_bytes(64),
	}
}

fn record(version: u64, payload: &[u8]) -> Record {
	record_at(version, version - BASE.as_u64() + 1, payload)
}

fn record_at(version: u64, index: u64, payload: &[u8]) -> Record {
	Record::new(
		LogVersion::new(version),
		LogIndex::new(index),
		Term::new(1),
		DateTime::from_nanos(i64::try_from(1000 + version).expect("test record timestamp fits in i64 nanos")),
		RecordKind::new(0),
		payload.to_vec(),
	)
}

fn versions(records: &[Record]) -> Vec<u64> {
	records.iter().map(|record| record.version.as_u64()).collect()
}

fn fixture(count: u64) -> (MemoryFs, Partition<MemoryFs, Clock>) {
	let fs = MemoryFs::new();
	fs.mkdir(Path::new("/log")).unwrap();
	let mut partition = Partition::create(
		fs.clone(),
		Clock::Mock(MockClock::from_millis(1_000)),
		Path::new(DIR),
		config(),
		BASE,
		LogIndex::new(1),
	)
	.unwrap();
	for step in 0..count {
		partition.append(&record(BASE.as_u64() + step, &[step as u8; 40])).unwrap();
	}
	sync(&fs, partition.dir(), partition.base()).unwrap();
	(fs, partition)
}

#[test]
fn a_sealed_segment_with_a_hole_before_its_end_is_refused() {
	let (fs, partition) = fixture(80);
	let sealed = partition.bases()[0];
	assert!(partition.bases().len() > 1, "the fixture must roll for there to be a sealed segment");
	drop(partition);
	let path = PathBuf::from(DIR).join(log_name(sealed));
	let len = fs.open(&path).unwrap().len().unwrap();
	fs.open_mut(&path).unwrap().pwrite(len, &[0u8; 64]).unwrap();

	let mut cursor = Cursor::open(&fs, Path::new(DIR), None, None).unwrap();

	let error = cursor.next_batch(1000).unwrap_err();
	assert!(matches!(error, StoreLogError::SegmentIncomplete { end, len: found, .. }
		if end.as_u64() == len && found == len + 64));
}

#[test]
fn a_segment_that_starts_at_or_below_the_one_before_it_is_refused() {
	let (fs, partition) = fixture(80);
	let bases = partition.bases().to_vec();
	assert!(bases.len() > 1, "the fixture must roll for there to be a boundary to cross");
	drop(partition);
	let second = PathBuf::from(DIR).join(log_name(bases[1]));
	let stale = record(BASE.as_u64(), &[0u8; 40]);
	fs.open_mut(&second).unwrap().pwrite(0, &stale.encode()).unwrap();

	let mut cursor = Cursor::open(&fs, Path::new(DIR), None, None).unwrap();

	let error = cursor.next_batch(1000).unwrap_err();
	assert!(matches!(error, StoreLogError::SegmentOutOfOrder { found, .. } if found == BASE));
}

#[test]
fn a_cursor_from_zero_reads_every_record_in_order() {
	let (fs, _partition) = fixture(6);

	let mut cursor = Cursor::open(&fs, Path::new(DIR), None, None).unwrap();

	assert_eq!(versions(&cursor.next_batch(10).unwrap()), vec![500, 501, 502, 503, 504, 505]);
}

#[test]
fn a_batch_never_returns_more_than_it_was_asked_for() {
	let (fs, _partition) = fixture(6);
	let mut cursor = Cursor::open(&fs, Path::new(DIR), None, None).unwrap();

	let first = cursor.next_batch(2).unwrap();
	let second = cursor.next_batch(2).unwrap();
	let rest = cursor.next_batch(10).unwrap();

	assert_eq!(versions(&first), vec![500, 501]);
	assert_eq!(versions(&second), vec![502, 503]);
	assert_eq!(versions(&rest), vec![504, 505]);
}

#[test]
fn a_cursor_resumes_strictly_above_the_version_it_was_opened_at() {
	let (fs, _partition) = fixture(6);

	let mut cursor = Cursor::open(&fs, Path::new(DIR), Some(LogVersion::new(502)), None).unwrap();

	assert_eq!(versions(&cursor.next_batch(10).unwrap()), vec![503, 504, 505]);
}

#[test]
fn a_caught_up_cursor_returns_nothing_and_stays_where_it_is() {
	let (fs, _partition) = fixture(3);
	let mut cursor = Cursor::open(&fs, Path::new(DIR), None, None).unwrap();
	cursor.next_batch(10).unwrap();

	let again = cursor.next_batch(10).unwrap();

	assert!(again.is_empty());
	assert_eq!(cursor.version(), Some(LogVersion::new(502)));
}

#[test]
fn a_cursor_picks_up_records_appended_after_it_caught_up() {
	let (fs, mut partition) = fixture(3);
	let mut cursor = Cursor::open(&fs, Path::new(DIR), None, None).unwrap();
	assert_eq!(versions(&cursor.next_batch(10).unwrap()), vec![500, 501, 502]);

	partition.append(&record(503, b"later")).unwrap();
	sync(&fs, partition.dir(), partition.base()).unwrap();

	assert_eq!(versions(&cursor.next_batch(10).unwrap()), vec![503]);
}

#[test]
fn a_cursor_walks_from_a_sealed_segment_into_the_one_after_it() {
	let (fs, mut partition) = fixture(6);
	partition.seal().unwrap();
	partition.append(&record_at(600, 7, b"next")).unwrap();
	sync(&fs, partition.dir(), partition.base()).unwrap();
	assert_eq!(partition.bases().len(), 2);

	let mut cursor = Cursor::open(&fs, Path::new(DIR), None, None).unwrap();

	assert_eq!(versions(&cursor.next_batch(20).unwrap()), vec![500, 501, 502, 503, 504, 505, 600]);
}

#[test]
fn a_batch_boundary_inside_a_sealed_segment_still_crosses_it() {
	let (fs, mut partition) = fixture(6);
	partition.seal().unwrap();
	partition.append(&record_at(600, 7, b"next")).unwrap();
	sync(&fs, partition.dir(), partition.base()).unwrap();
	let mut cursor = Cursor::open(&fs, Path::new(DIR), None, None).unwrap();

	assert_eq!(versions(&cursor.next_batch(6).unwrap()), vec![500, 501, 502, 503, 504, 505]);
	assert_eq!(versions(&cursor.next_batch(6).unwrap()), vec![600]);
}

#[test]
fn a_version_below_the_oldest_surviving_segment_is_refused() {
	let (fs, mut partition) = fixture(6);
	partition.seal().unwrap();
	partition.append(&record_at(600, 7, b"next")).unwrap();
	sync(&fs, partition.dir(), partition.base()).unwrap();
	let tail = partition.last_index().unwrap();
	partition.commit(tail).unwrap();
	partition.compact_to(tail).unwrap();
	drop_compacted(&mut partition).unwrap();
	assert_eq!(partition.bases(), [LogVersion::new(600)]);

	let error = Cursor::open(&fs, Path::new(DIR), Some(LogVersion::new(502)), None).err().unwrap();

	assert!(
		matches!(
			error,
			StoreLogError::Purged {
				requested,
				oldest,
				..
			} if requested == LogVersion::new(502) && oldest == LogVersion::new(600)
		),
		"{error:?}"
	);
}

#[test]
fn a_cursor_opened_from_a_readers_hint_starts_where_that_reader_stopped() {
	let (_fs, partition) = fixture(6);
	partition.register("flow-3").unwrap();
	partition.record("flow-3", LogVersion::new(503)).unwrap();

	let mut cursor = partition.cursor("flow-3").unwrap();

	assert_eq!(versions(&cursor.next_batch(10).unwrap()), vec![504, 505]);
}

#[test]
fn a_bounded_cursor_stops_at_its_end_before_a_record_still_being_written() {
	// Without the bound, bytes of a write still in flight read as corruption in the middle of the segment.
	let (fs, partition) = fixture(3);
	let end = (partition.base(), partition.segment().head());
	let path = PathBuf::from(DIR).join(log_name(partition.base()));
	let mut in_flight = record(503, &[7u8; 40]).encode();
	let last = in_flight.len() - 1;
	in_flight[last] ^= 0xff;
	in_flight.extend(record(504, &[8u8; 40]).encode());
	fs.open_mut(&path).unwrap().pwrite(end.1.as_u64(), &in_flight).unwrap();
	let unbounded = Cursor::open(&fs, Path::new(DIR), None, None).and_then(|mut cursor| cursor.next_batch(10));
	assert!(
		matches!(unbounded, Err(StoreLogError::SegmentCorrupt { offset, .. }) if offset == end.1),
		"precondition: the bytes past the end must read as corruption to an unbounded cursor"
	);

	let mut cursor = Cursor::open_bounded(&fs, Path::new(DIR), None, None, Some(end)).unwrap();
	let read = cursor.next_batch(10);
	let caught_up = Cursor::open_bounded(&fs, Path::new(DIR), Some(LogVersion::new(502)), None, Some(end))
		.and_then(|mut cursor| cursor.next_batch(10));

	assert_eq!(read.map(|records| versions(&records)), Ok(vec![500, 501, 502]), "a read must stop at its end");
	assert_eq!(
		caught_up.map(|records| versions(&records)),
		Ok(Vec::new()),
		"a seek to the last record must not scan past the end either"
	);
}

pub(crate) fn drain<F: Filesystem + Open + ReadDir>(fs: &F, dir: &Path) -> Result<Vec<Record>, StoreLogError> {
	let mut cursor = Cursor::open(fs, dir, None, None)?;
	let mut out = Vec::new();
	loop {
		let batch = cursor.next_batch(1024)?;
		if batch.is_empty() {
			return Ok(out);
		}
		out.extend(batch);
	}
}

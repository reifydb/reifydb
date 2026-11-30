// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::log::{LogIndex, LogVersion, RecordKind, Term};
use reifydb_runtime::io::fs::{Mkdir, memory::MemoryFs};
use reifydb_value::value::datetime::DateTime;

use super::*;

const CAPACITY: ByteSize = ByteSize::from_bytes(4096);

fn fixture() -> (MemoryFs, PathBuf) {
	let fs = MemoryFs::new();
	fs.mkdir(Path::new("/log")).unwrap();
	(fs, PathBuf::from("/log/0.log"))
}

fn record(version: u64, payload: &[u8]) -> Record {
	Record::new(
		LogVersion::new(version),
		LogIndex::new(version),
		Term::new(1),
		DateTime::from_nanos(i64::try_from(1000 + version).expect("test record timestamp fits in i64 nanos")),
		RecordKind::new(0),
		payload.to_vec(),
	)
}

fn poke(fs: &MemoryFs, path: &Path, offset: u64, bytes: &[u8]) {
	let file = fs.open_mut(path).unwrap();
	assert_eq!(file.pwrite(offset, bytes).unwrap(), bytes.len());
}

#[test]
fn a_fresh_segment_scans_as_empty_and_terminates_on_unwritten_bytes() {
	let (fs, path) = fixture();
	Segment::create(&fs, &path, CAPACITY).unwrap();

	let scan = scan(&fs, &path).unwrap();

	assert_eq!(scan.records, vec![]);
	assert_eq!(scan.end, LogOffset::ZERO);
	assert_eq!(scan.stop, Stop::Unwritten);
}

#[test]
fn appended_records_scan_back_in_order_and_byte_identical() {
	let (fs, path) = fixture();
	let mut segment = Segment::create(&fs, &path, CAPACITY).unwrap();
	let written = vec![record(1, b"alpha"), record(2, b""), record(3, &[0xffu8; 300])];
	for entry in &written {
		segment.append(entry).unwrap();
	}
	sync_path(&fs, &path).unwrap();

	let scan = scan(&fs, &path).unwrap();

	assert_eq!(scan.records, written);
	assert_eq!(scan.stop, Stop::Unwritten);
}

#[test]
fn a_flipped_payload_bit_stops_the_scan_at_that_record() {
	let (fs, path) = fixture();
	let mut segment = Segment::create(&fs, &path, CAPACITY).unwrap();
	let first = record(1, b"survivor");
	segment.append(&first).unwrap();
	let second_at = segment.append(&record(2, b"victim")).unwrap();
	sync_path(&fs, &path).unwrap();
	let mut byte = [0u8; 1];
	fs.open(&path).unwrap().pread(second_at.as_u64() + HEADER_BYTES as u64, &mut byte).unwrap();
	poke(&fs, &path, second_at.as_u64() + HEADER_BYTES as u64, &[byte[0] ^ 0x01]);

	let scan = scan(&fs, &path).unwrap();

	assert_eq!(scan.records, vec![first]);
	assert_eq!(scan.stop, Stop::Corrupt(second_at));
}

#[test]
fn recover_is_a_fixed_point() {
	let (fs, path) = fixture();
	let mut segment = Segment::create(&fs, &path, CAPACITY).unwrap();
	segment.append(&record(1, b"a")).unwrap();
	segment.append(&record(2, b"b")).unwrap();
	let torn_at = segment.append(&record(3, b"c")).unwrap();
	sync_path(&fs, &path).unwrap();
	poke(&fs, &path, torn_at.as_u64() + 8, &[0xff]);

	let (first_pass, first_scan) = Segment::<MemoryFs>::recover(&fs, &path).unwrap();
	let (second_pass, second_scan) = Segment::<MemoryFs>::recover(&fs, &path).unwrap();

	assert_eq!(first_scan.records, second_scan.records);
	assert_eq!(first_scan.end, second_scan.end);
	assert_eq!(first_pass.head(), second_pass.head());
	assert_eq!(first_pass.head(), torn_at);
	assert_eq!(second_scan.stop, Stop::Corrupt(torn_at));
}

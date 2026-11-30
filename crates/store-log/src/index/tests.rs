// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::log::{RecordKind, Term};
use reifydb_runtime::io::fs::{Mkdir, memory::MemoryFs};
use reifydb_value::value::datetime::DateTime;

use super::*;
use crate::segment::{Segment, scan, sync_path};

const BASE: LogVersion = LogVersion::new(100);
const BASE_INDEX: LogIndex = LogIndex::new(1);
const INTERVAL: ByteSize = ByteSize::from_bytes(64);

fn fixture() -> (MemoryFs, PathBuf) {
	let fs = MemoryFs::new();
	fs.mkdir(Path::new("/log")).unwrap();
	(fs, PathBuf::from("/log/0.index"))
}

fn version(offset: u64) -> LogVersion {
	LogVersion::new(BASE.as_u64() + offset)
}

fn index_at(offset: u64) -> LogIndex {
	LogIndex::new(BASE_INDEX.as_u64() + offset)
}

#[test]
fn a_fresh_index_carries_the_magic_and_its_base_version() {
	let (fs, path) = fixture();
	let index = Index::create(&fs, &path, BASE, BASE_INDEX, INTERVAL).unwrap();

	assert_eq!(index.header(), Header::new(BASE, BASE_INDEX));
	assert_eq!(read(&fs, &path).unwrap(), (Header::new(BASE, BASE_INDEX), vec![]));
}

#[test]
fn an_appended_entry_survives_a_reread() {
	let (fs, path) = fixture();
	let mut index = Index::create(&fs, &path, BASE, BASE_INDEX, INTERVAL).unwrap();
	assert!(index.append(BASE, BASE_INDEX, LogOffset::ZERO).unwrap());
	assert!(index.append(version(9), index_at(1), LogOffset::new(512)).unwrap());
	index.sync().unwrap();

	let (_, entries) = read(&fs, &path).unwrap();

	assert_eq!(
		entries,
		vec![
			Entry {
				version: BASE,
				index: BASE_INDEX,
				offset: LogOffset::ZERO
			},
			Entry {
				version: version(9),
				index: index_at(1),
				offset: LogOffset::new(512)
			}
		]
	);
}

#[test]
fn a_lookup_never_lands_above_the_version_it_was_given() {
	let entries = pair();

	assert_eq!(offset_of(&entries, LogVersion::new(5)), LogOffset::ZERO);
	assert_eq!(offset_of(&entries, LogVersion::new(10)), LogOffset::ZERO);
	assert_eq!(offset_of(&entries, LogVersion::new(19)), LogOffset::ZERO);
	assert_eq!(offset_of(&entries, LogVersion::new(20)), LogOffset::new(800));
	assert_eq!(offset_of(&entries, LogVersion::new(999)), LogOffset::new(800));
}

#[test]
fn recovery_drops_an_entry_the_log_does_not_back() {
	let fs = MemoryFs::new();
	fs.mkdir(Path::new("/log")).unwrap();
	let log = PathBuf::from("/log/0.log");
	let path = PathBuf::from("/log/0.index");
	let mut segment = Segment::create(&fs, &log, ByteSize::from_bytes(4096)).unwrap();
	segment.append(&Record::new(
		BASE,
		BASE_INDEX,
		Term::new(1),
		DateTime::from_nanos(1),
		RecordKind::new(0),
		b"a".to_vec(),
	))
	.unwrap();
	sync_path(&fs, &log).unwrap();
	let mut index = Index::create(&fs, &path, BASE, BASE_INDEX, INTERVAL).unwrap();
	index.append(BASE, BASE_INDEX, LogOffset::ZERO).unwrap();
	index.append(version(1), index_at(1), LogOffset::new(2048)).unwrap();
	index.sync().unwrap();

	let scanned = scan(&fs, &log).unwrap();
	let (recovered, recovery) = Index::<MemoryFs>::recover(&fs, &path, INTERVAL, &scanned).unwrap();

	assert_eq!(recovery.read, 2);
	assert_eq!(recovery.kept, 1);
	assert_eq!(
		recovered.entries(),
		[Entry {
			version: BASE,
			index: BASE_INDEX,
			offset: LogOffset::ZERO
		}]
	);
}

fn pair() -> Vec<Entry> {
	vec![
		Entry {
			version: LogVersion::new(10),
			index: LogIndex::new(1),
			offset: LogOffset::ZERO,
		},
		Entry {
			version: LogVersion::new(20),
			index: LogIndex::new(7),
			offset: LogOffset::new(800),
		},
	]
}

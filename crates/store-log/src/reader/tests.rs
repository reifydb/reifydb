// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::io::fs::{Mkdir, OpenMut, Pwrite, memory::MemoryFs};

use super::{id_length::IdLength, *};

const DIR: &str = "/log/p0";

fn fixture() -> MemoryFs {
	let fs = MemoryFs::new();
	fs.mkdir(Path::new("/log")).unwrap();
	fs.mkdir(Path::new(DIR)).unwrap();
	fs
}

fn dir() -> &'static Path {
	Path::new(DIR)
}

#[test]
fn an_id_that_is_not_a_usable_file_name_is_refused() {
	for id in ["", ".", "..", "a/b", "../escape", "flow 3", "x.staging"] {
		assert!(matches!(path_of(dir(), id), Err(StoreLogError::InvalidReaderId { .. })), "{id}");
	}
	assert!(path_of(dir(), &"a".repeat(IdLength::MAX.bytes() + 1)).is_err());

	assert!(path_of(dir(), "flow-3").is_ok());
	assert!(path_of(dir(), &"a".repeat(IdLength::MAX.bytes())).is_ok());
}

#[test]
fn a_registered_reader_pins_at_zero_until_it_records() {
	let fs = fixture();
	register(&fs, dir(), "flow-3").unwrap();

	assert_eq!(log_floor(&fs, dir()).unwrap(), Some(LogVersion::ZERO));

	record(&fs, dir(), "flow-3", LogVersion::new(900)).unwrap();

	assert_eq!(log_floor(&fs, dir()).unwrap(), Some(LogVersion::new(900)));
}

#[test]
fn the_log_floor_is_the_minimum_over_every_reader() {
	let fs = fixture();
	register(&fs, dir(), "flow-3").unwrap();
	register(&fs, dir(), "operator").unwrap();
	record(&fs, dir(), "flow-3", LogVersion::new(900)).unwrap();
	record(&fs, dir(), "operator", LogVersion::new(400)).unwrap();

	assert_eq!(log_floor(&fs, dir()).unwrap(), Some(LogVersion::new(400)));
}

#[test]
fn no_readers_directory_at_all_means_no_log_floor() {
	let fs = fixture();

	assert_eq!(log_floor(&fs, dir()).unwrap(), None);

	register(&fs, dir(), "flow-3").unwrap();
	unregister(&fs, dir(), "flow-3").unwrap();

	assert_eq!(log_floor(&fs, dir()).unwrap(), None);
}

#[test]
fn a_hint_that_does_not_decode_pins_at_zero() {
	let fs = fixture();
	register(&fs, dir(), "flow-3").unwrap();
	record(&fs, dir(), "flow-3", LogVersion::new(900)).unwrap();

	let file = fs.open_mut(&path_of(dir(), "flow-3").unwrap()).unwrap();
	file.pwrite(0, &[0u8; HINT_BYTES]).unwrap();

	assert_eq!(log_floor(&fs, dir()).unwrap(), Some(LogVersion::ZERO));
}

#[test]
fn a_staging_file_left_by_a_crash_is_not_read_as_a_hint() {
	let fs = fixture();
	register(&fs, dir(), "flow-3").unwrap();
	record(&fs, dir(), "flow-3", LogVersion::new(900)).unwrap();
	let staged = staging(&path_of(dir(), "flow-3").unwrap());
	let file = fs.create(&staged, HINT_BYTES as u64).unwrap();
	file.pwrite(0, &Hint::new(LogVersion::ZERO).encode()).unwrap();

	assert_eq!(log_floor(&fs, dir()).unwrap(), Some(LogVersion::new(900)));
}

#[test]
fn recording_against_an_id_that_was_never_registered_is_refused() {
	let fs = fixture();

	assert!(matches!(record(&fs, dir(), "flow-3", LogVersion::new(900)), Err(StoreLogError::NotFound(_))));
	assert_eq!(log_floor(&fs, dir()).unwrap(), None);
}

#[test]
fn registering_twice_is_refused_rather_than_resetting_the_hint() {
	let fs = fixture();
	register(&fs, dir(), "flow-3").unwrap();
	record(&fs, dir(), "flow-3", LogVersion::new(900)).unwrap();

	assert!(matches!(register(&fs, dir(), "flow-3"), Err(StoreLogError::AlreadyExists(_))));
	assert_eq!(log_floor(&fs, dir()).unwrap(), Some(LogVersion::new(900)));
}

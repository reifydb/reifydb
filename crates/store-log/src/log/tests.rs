// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::log::{RecordKind, Term, meta::partitions::Partitions};
use reifydb_runtime::{
	context::clock::{Clock, MockClock},
	io::fs::{Pwrite, memory::MemoryFs},
};
use reifydb_value::{
	byte_size::ByteSize,
	value::{datetime::DateTime, duration::Duration},
};

use super::*;
use crate::partition::tests::drain;

const DIR: &str = "/log";

fn config() -> Config {
	Config {
		segment_bytes: ByteSize::from_bytes(512),
		segment_age: Duration::from_seconds_const(60),
		index_interval: ByteSize::from_bytes(64),
	}
}

fn record(version: u64, index: u64) -> Record {
	Record::new(
		LogVersion::new(version),
		LogIndex::new(index),
		Term::new(1),
		DateTime::from_nanos(i64::try_from(1000 + version).expect("test record timestamp fits in i64 nanos")),
		RecordKind::new(0),
		vec![0xab; 20],
	)
}

fn clock() -> Clock {
	Clock::Mock(MockClock::from_millis(1_000))
}

fn fixture() -> (MemoryFs, Log<MemoryFs, Clock>) {
	let fs = MemoryFs::new();
	let log = Log::create_detached(fs.clone(), clock(), Path::new(DIR), config(), 2).unwrap();
	(fs, log)
}

fn versions(log: &Log<MemoryFs, Clock>, partition: u32) -> Vec<u64> {
	log.read(partition, |partition| drain(partition)).unwrap().unwrap().iter().map(|r| r.version.as_u64()).collect()
}

#[test]
fn a_created_log_writes_its_meta_and_one_directory_per_partition() {
	let (fs, log) = fixture();

	assert_eq!(log.meta().partitions, 2);
	assert_eq!(load(&fs, Path::new("/log/meta")).unwrap(), log.meta());
	assert!(fs.open(Path::new("/log/p0")).is_ok() || fs.read_dir(Path::new("/log/p0")).is_ok());
	assert!(fs.read_dir(Path::new("/log/p1")).is_ok());
}

#[test]
fn meta_config_survives_a_reopen_and_drives_the_partitions() {
	let (fs, log) = fixture();
	log.append(0, &record(1, 1)).unwrap();
	log.sync().unwrap();
	drop(log);

	let (reopened, _) = Log::open_detached(fs, clock(), Path::new(DIR)).unwrap();

	assert_eq!(reopened.meta().segment_bytes, ByteSize::from_bytes(512));
	assert_eq!(reopened.meta().index_interval, ByteSize::from_bytes(64));
	assert_eq!(reopened.segment_bytes(0).unwrap(), ByteSize::from_bytes(512));
}

#[test]
fn opening_is_a_fixed_point() {
	let (fs, log) = fixture();
	log.append(0, &record(10, 1)).unwrap();
	log.append(1, &record(20, 1)).unwrap();
	log.append(1, &record(30, 2)).unwrap();
	log.sync().unwrap();
	drop(log);

	let (once, _) = Log::open_detached(fs.clone(), clock(), Path::new(DIR)).unwrap();
	let after_once = (versions(&once, 0), versions(&once, 1), once.head());
	drop(once);
	let (twice, _) = Log::open_detached(fs, clock(), Path::new(DIR)).unwrap();

	assert_eq!((versions(&twice, 0), versions(&twice, 1), twice.head()), after_once);
}

#[test]
fn an_idle_partition_costs_the_others_nothing() {
	let (fs, log) = fixture();
	log.append(1, &record(1, 1)).unwrap();
	for version in 2..=8u64 {
		log.append(0, &record(version, version)).unwrap();
	}
	log.sync().unwrap();
	drop(log);

	let (reopened, _) = Log::open_detached(fs, clock(), Path::new(DIR)).unwrap();

	assert_eq!(versions(&reopened, 0), vec![2, 3, 4, 5, 6, 7, 8]);
	assert_eq!(versions(&reopened, 1), vec![1]);
}

#[test]
fn a_synced_log_reports_its_appends_durable() {
	let fs = MemoryFs::new();
	let log = Log::create_detached(fs, clock(), Path::new(DIR), config(), 2).unwrap();
	log.append(0, &record(1, 1)).unwrap();

	log.flush(0).unwrap();

	assert_eq!(log.durable(0).unwrap(), Some(LogVersion::new(1)));
}

#[test]
fn the_head_never_runs_ahead_of_what_is_durable() {
	let fs = MemoryFs::new();
	let log = Log::create_detached(fs, clock(), Path::new(DIR), config(), 2).unwrap();
	log.append(0, &record(10, 1)).unwrap();

	assert!(log.head() <= log.durable(0).unwrap());
}

#[test]
fn the_head_is_the_highest_version_durable_anywhere() {
	let (fs, log) = fixture();
	log.append(0, &record(10, 1)).unwrap();
	log.append(1, &record(40, 1)).unwrap();
	log.append(0, &record(20, 2)).unwrap();
	log.sync().unwrap();
	drop(log);

	let (reopened, _) = Log::open_detached(fs, clock(), Path::new(DIR)).unwrap();

	assert_eq!(reopened.head(), Some(LogVersion::new(40)));
}

#[test]
fn a_commit_may_half_survive_across_partitions() {
	let (fs, log) = fixture();
	log.append(0, &record(10, 1)).unwrap();
	log.append(1, &record(30, 1)).unwrap();
	log.sync().unwrap();
	drop(log);

	let (reopened, _) = Log::open_detached(fs, clock(), Path::new(DIR)).unwrap();

	assert_eq!(versions(&reopened, 0), vec![10]);
	assert_eq!(versions(&reopened, 1), vec![30]);
}

#[test]
fn a_meta_with_a_foreign_magic_is_refused() {
	let (fs, log) = fixture();
	drop(log);
	let file = fs.open_mut(Path::new("/log/meta")).unwrap();
	file.pwrite(0, &0u32.to_le_bytes()).unwrap();
	file.sync_data().unwrap();

	let opened = Log::open_detached(fs, clock(), Path::new(DIR)).err();

	assert!(matches!(opened, Some(StoreLogError::MetaMagic { .. })), "got {opened:?}");
}

#[test]
fn a_meta_with_a_flipped_bit_is_refused_rather_than_opened_on_the_wrong_partition_count() {
	let (fs, log) = fixture();
	drop(log);
	let file = fs.open_mut(Path::new("/log/meta")).unwrap();
	let mut buf = [0u8; META_BYTES];
	file.pread(0, &mut buf).unwrap();
	buf[12] ^= 0x01;
	file.pwrite(0, &buf).unwrap();
	file.sync_data().unwrap();

	let opened = Log::open_detached(fs, clock(), Path::new(DIR)).err();

	assert!(matches!(opened, Some(StoreLogError::MetaCorrupt(_))), "got {opened:?}");
}

#[test]
fn a_partition_beyond_the_count_is_named_in_the_error() {
	let (_fs, log) = fixture();

	let appended = log.append(Partitions::DEFAULT.partitions(), &record(1, 1)).err();

	assert!(
		matches!(
			appended,
			Some(StoreLogError::NoSuchPartition {
				count: 2,
				requested: 4,
				..
			})
		),
		"got {appended:?}"
	);
}

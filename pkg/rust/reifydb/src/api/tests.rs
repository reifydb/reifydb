// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fs,
	os::unix::fs::MetadataExt,
	path::{Path, PathBuf},
};

use reifydb_sqlite::{DbPath, SqliteConfig, SynchronousMode};
use reifydb_value::byte_size::ByteSize;

use crate::api::{embedded, multi_sqlite_config, operator_sqlite_config, single_sqlite_config, wal_dir};

#[test]
fn every_store_that_moves_a_commit_log_position_syncs_each_commit() {
	// Without FULL a power loss rolls a store back below log records that were already deleted.
	for inherited in [None, Some(SynchronousMode::Off), Some(SynchronousMode::Normal), Some(SynchronousMode::Full)]
	{
		let user = SqliteConfig::new("/data/app.reifydb").synchronous_mode(inherited);
		for (store, config) in [
			("multi.db", multi_sqlite_config(&user)),
			("single.db", single_sqlite_config(&user)),
			("operator.db", operator_sqlite_config(&user)),
		] {
			assert_eq!(
				config.synchronous_mode,
				Some(SynchronousMode::Full),
				"{store} opened from a config with synchronous mode {inherited:?} does not sync each commit"
			);
		}
	}
}

#[test]
fn operator_db_keeps_its_place_and_takes_only_the_sync_mode_and_checkpoint_from_the_store() {
	// A moved file would open empty beside a commit log that already deleted its records.
	let user = SqliteConfig::new("/data/app.reifydb");
	for (path, expected) in [
		(DbPath::File("/data/app.reifydb".into()), DbPath::File("/data/app/operator.db".into())),
		(DbPath::Memory("/data/app.reifydb".into()), DbPath::Memory("/data/app/operator.db".into())),
		(DbPath::Tmpfs("/data/app.reifydb".into()), DbPath::Tmpfs("/data/app/operator.db".into())),
	] {
		let config = operator_sqlite_config(&SqliteConfig {
			path,
			..user.clone()
		});
		assert_eq!(format!("{:?}", config.path), format!("{expected:?}"));
		assert_eq!(config.wal_autocheckpoint, None, "an inherited value would override the catalog key");
		assert_eq!(config.read_pool_size, user.read_pool_size);
		assert_eq!(config.cache_size, user.cache_size);
	}
}

#[test]
fn only_operator_db_gets_small_pages() {
	// Small pages double the multi file, and full size pages write far more operator bytes per flush.
	let user = SqliteConfig::new("/data/app.reifydb").page_size(ByteSize::from_kib(8));

	assert_eq!(operator_sqlite_config(&user).page_size, Some(ByteSize::from_kib(1)));
	assert_eq!(multi_sqlite_config(&user).page_size, Some(ByteSize::from_kib(8)));
	assert_eq!(single_sqlite_config(&user).page_size, Some(ByteSize::from_kib(8)));
}

#[test]
fn only_a_database_on_a_real_disk_reserves_its_commit_log_files() {
	// In memory the reserve zeroes every block at each start; on disk, skipping it lets a full disk fail a commit.
	let reserves: [(fn(PathBuf) -> DbPath, bool); 3] =
		[(DbPath::File, true), (DbPath::Memory, false), (DbPath::Tmpfs, false)];
	for (place, expected) in reserves {
		let (config, _guard) = SqliteConfig::test();
		let DbPath::Memory(path) = config.path.clone() else {
			panic!("a test database must live in memory");
		};
		let config = SqliteConfig {
			path: place(path),
			..config
		};
		let dir = wal_dir(&config);
		let name = format!("{:?}", config.path);
		let mut db = embedded::sqlite(config).build().unwrap();

		let logs = log_files(&dir);
		assert!(!logs.is_empty(), "{name} has no commit log file");
		for log in logs {
			let meta = fs::metadata(&log).unwrap();
			assert!(meta.len() > 0);
			assert_eq!(meta.blocks() * 512 >= meta.len(), expected, "{name}: {}", log.display());
		}
		db.stop().unwrap();
	}
}

fn log_files(dir: &Path) -> Vec<PathBuf> {
	fs::read_dir(dir)
		.unwrap()
		.map(|entry| entry.unwrap().path())
		.flat_map(|path| match path.is_dir() {
			true => log_files(&path),
			false => vec![path],
		})
		.filter(|path| path.extension().is_some_and(|extension| extension == "log"))
		.collect()
}

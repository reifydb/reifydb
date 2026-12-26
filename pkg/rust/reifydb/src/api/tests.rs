// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sqlite::{DbPath, SqliteConfig, SynchronousMode};
use reifydb_value::byte_size::ByteSize;

use crate::api::{multi_sqlite_config, operator_sqlite_config, single_sqlite_config};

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

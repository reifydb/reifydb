// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	thread,
	time::{Duration as StdDuration, Instant},
};

use reifydb::{
	ConfigKey, SqliteConfig, Value, transaction_impl::multi::transaction::api::MultiStorage,
	value::value::duration::Duration,
};
use reifydb_testing::{db::TestDb, prelude::*, tempdir::temp_dir};

#[test]
fn a_full_buffer_is_flushed_long_before_the_interval() {
	// The limit works only if the running database really starts the early flush; a task nobody starts never runs.
	temp_dir(|dir| {
		let db = TestDb::builder()
			.running_clock()
			.with_configs([
				(ConfigKey::MultiFlushInterval, Value::Duration(Duration::from_seconds_const(3_600))),
				(ConfigKey::MultiBufferBytes, Value::Uint64(4_096)),
			])
			.sqlite(SqliteConfig::new(dir.join("db.reifydb")));
		db.admin("create namespace test");
		db.admin("create table test::t { id: int32, text: utf8 }");
		for id in 0..100 {
			db.command(&format!("insert test::t [{{ id: {id}, text: '{}' }}]", "x".repeat(200)));
		}
		let in_memory = || db.engine().multi().store().commit_metrics().resident_bytes;

		let deadline = Instant::now() + StdDuration::from_secs(20);
		while in_memory().as_bytes() > 8_192 {
			assert!(Instant::now() < deadline, "still {:?} in memory", in_memory());
			thread::sleep(StdDuration::from_millis(100));
		}
		Ok(())
	})
	.unwrap();
}

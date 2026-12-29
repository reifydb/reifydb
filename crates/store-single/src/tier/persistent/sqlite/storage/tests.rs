// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing_base::tempdir::temp_dir;

use super::*;

#[test]
fn every_connection_reports_wal() {
	temp_dir(|dir| {
		let storage = SqlitePersistentStorage::new(SqliteConfig::new(dir.join("single.db")));

		let guard = storage.inner.conn.lock();
		let conn = guard.as_ref().expect("write connection is present");
		let mode: String = conn.pragma_query_value(None, "journal_mode", |r| r.get(0)).unwrap();
		assert_eq!(mode, "wal", "the writer must run in wal");
		drop(guard);

		let reader = storage.inner.readers.acquire();
		let conn = reader.as_ref().expect("read connection is present");
		let mode: String = conn.pragma_query_value(None, "journal_mode", |r| r.get(0)).unwrap();
		assert_eq!(mode, "wal", "a reader that is not in wal cannot read while the writer writes");

		Ok(())
	})
	.unwrap();
}

#[test]
fn the_store_opens_one_writer_and_a_reader_per_configured_pool_slot() {
	temp_dir(|dir| {
		let storage = SqlitePersistentStorage::new(SqliteConfig::new(dir.join("single.db")).read_pool_size(3));

		assert_eq!(storage.inner.readers.conns.len(), 3, "each pool slot must own its own connection");
		assert!(storage.inner.conn.lock().is_some(), "the single writer must be present");

		let first = storage.inner.readers.acquire();
		let second = storage.inner.readers.acquire();
		assert!(first.is_some() && second.is_some(), "two readers must be usable at the same time");

		Ok(())
	})
	.unwrap();
}

#[test]
fn a_write_leaves_a_wal_companion_beside_a_fresh_database() {
	temp_dir(|dir| {
		let storage = SqlitePersistentStorage::new(SqliteConfig::new(dir.join("single.db")));
		storage.set(vec![(EncodedKey::new(vec![1]), Some(CowVec::new(vec![2])))]).unwrap();

		assert!(dir.join("single.db-wal").exists(), "no -wal companion means the write-ahead log is gone");
		assert!(dir.join("single.db-shm").exists(), "no -shm companion means the write-ahead log is gone");

		Ok(())
	})
	.unwrap();
}

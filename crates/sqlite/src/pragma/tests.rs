// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{env::temp_dir, fs::remove_file, path::PathBuf};

use reifydb_value::byte_size::ByteSize;
use rusqlite::Connection;
use uuid::Uuid;

use super::{apply, apply_read_only};
use crate::SqliteConfig;

fn scratch(name: &str) -> (Connection, PathBuf) {
	let path = temp_dir().join(format!("reifydb_pragma_{name}_{}.db", Uuid::new_v4()));
	let conn = Connection::open(&path).unwrap();
	(conn, path)
}

fn cleanup(conn: Connection, path: PathBuf) {
	drop(conn);
	let _ = remove_file(&path);
	let _ = remove_file(path.with_extension("db-wal"));
	let _ = remove_file(path.with_extension("db-shm"));
}

#[test]
fn a_none_pragma_is_never_issued_and_sqlites_own_default_survives() {
	let (conn, path) = scratch("none");
	let config = SqliteConfig::new(&path).cache_size(ByteSize::from_kib(4321)).cache_size(None);

	apply(&conn, &config).unwrap();

	let cache_size: i64 = conn.pragma_query_value(None, "cache_size", |r| r.get(0)).unwrap();
	assert_eq!(cache_size, -2000, "an unset cache_size must leave SQLite's own default in place");

	cleanup(conn, path);
}

#[test]
fn apply_always_leaves_a_fresh_database_in_wal() {
	let (conn, path) = scratch("journal_wal");
	let fresh: String = conn.pragma_query_value(None, "journal_mode", |r| r.get(0)).unwrap();
	assert_eq!(fresh, "delete", "a fresh database must start on a rollback journal for this test to bite");

	apply(&conn, &SqliteConfig::new(&path)).unwrap();
	let mode: String = conn.pragma_query_value(None, "journal_mode", |r| r.get(0)).unwrap();
	assert_eq!(mode, "wal", "apply must always switch the database to wal");

	cleanup(conn, path);
}

#[test]
fn an_explicit_zero_still_issues_the_pragma() {
	let (conn, path) = scratch("zero");

	apply(&conn, &SqliteConfig::new(&path).cache_size(ByteSize::ZERO)).unwrap();

	let cache_size: i64 = conn.pragma_query_value(None, "cache_size", |r| r.get(0)).unwrap();
	assert_eq!(cache_size, 0, "an explicit zero must be issued, not mistaken for unset");

	cleanup(conn, path);
}

#[test]
fn the_read_only_path_decides_each_pragma_independently() {
	let (conn, path) = scratch("readonly");
	let config = SqliteConfig::new(&path).mmap_size(None).cache_size(ByteSize::from_kib(1500));

	apply_read_only(&conn, &config).unwrap();

	let mmap_size: i64 = conn.pragma_query_value(None, "mmap_size", |r| r.get(0)).unwrap();
	let cache_size: i64 = conn.pragma_query_value(None, "cache_size", |r| r.get(0)).unwrap();

	assert_eq!(mmap_size, 0, "an unset mmap_size must leave SQLite's default of 0");
	assert_eq!(cache_size, -1500, "a set cache_size must still be issued alongside a skipped one");

	cleanup(conn, path);
}

#[test]
fn test_apply_converts_units_for_pragmas() {
	let path = temp_dir().join(format!("reifydb_pragma_{}.db", Uuid::new_v4()));
	let conn = Connection::open(&path).unwrap();

	apply(&conn, &SqliteConfig::new(&path)).unwrap();

	let cache_size: i64 = conn.pragma_query_value(None, "cache_size", |r| r.get(0)).unwrap();
	let page_size: i64 = conn.pragma_query_value(None, "page_size", |r| r.get(0)).unwrap();
	let mmap_size: i64 = conn.pragma_query_value(None, "mmap_size", |r| r.get(0)).unwrap();
	let secure_delete: i64 = conn.pragma_query_value(None, "secure_delete", |r| r.get(0)).unwrap();

	assert_eq!(cache_size, -2000, "cache_size must be the KiB count negated");
	assert_eq!(page_size, 4096, "page_size must be raw bytes");
	assert_eq!(mmap_size, 67_108_864, "mmap_size must be raw bytes (64 MiB)");

	assert_eq!(secure_delete, 2, "secure_delete must be FAST (2), not ON (1)");

	drop(conn);
	let _ = remove_file(&path);
	let _ = remove_file(path.with_extension("db-wal"));
	let _ = remove_file(path.with_extension("db-shm"));
}

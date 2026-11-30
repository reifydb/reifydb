// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{env::temp_dir, fs, path::PathBuf};

use rusqlite::Connection;
use uuid::Uuid;

use super::WalConnection;

fn scratch(name: &str) -> PathBuf {
	temp_dir().join(format!("reifydb_wal_{name}_{}.db", Uuid::new_v4()))
}

fn open(path: &PathBuf) -> Connection {
	let conn = Connection::open(path).unwrap();
	conn.pragma_update(None, "journal_mode", "wal").unwrap();
	conn.pragma_update(None, "synchronous", "NORMAL").unwrap();
	conn
}

fn write(conn: &Connection, rows: usize) {
	conn.execute_batch("CREATE TABLE IF NOT EXISTS t (x BLOB)").unwrap();
	for _ in 0..rows {
		conn.execute("INSERT INTO t VALUES (randomblob(8192))", []).unwrap();
	}
}

fn wal_len(path: &PathBuf) -> u64 {
	let mut wal = path.clone().into_os_string();
	wal.push("-wal");
	fs::metadata(PathBuf::from(wal)).map(|meta| meta.len()).unwrap_or(0)
}

fn cleanup(path: PathBuf) {
	for suffix in ["", "-wal", "-shm"] {
		let mut file = path.clone().into_os_string();
		file.push(suffix);
		let _ = fs::remove_file(PathBuf::from(file));
	}
}

#[test]
fn a_commit_is_not_reported_checkpointed_until_a_checkpoint_covers_it() {
	let path = scratch("commit");
	let wal = WalConnection::new(open(&path), 1).unwrap();
	write(&wal, 4);
	wal.committed(1);
	assert_eq!(wal.progress().checkpointed_through(), None, "a commit alone must not move progress");
	wal.checkpoint_if_due().unwrap();
	assert_eq!(wal.progress().checkpointed_through(), Some(1), "a full checkpoint must cover the commit");
	drop(wal);
	cleanup(path);
}

#[test]
fn below_the_threshold_no_checkpoint_runs() {
	let path = scratch("threshold");
	let wal = WalConnection::new(open(&path), u32::MAX).unwrap();
	write(&wal, 4);
	wal.committed(1);
	wal.checkpoint_if_due().unwrap();
	assert_eq!(wal.progress().checkpointed_through(), None, "no checkpoint may run below the threshold");
	wal.set_threshold(1);
	wal.checkpoint_if_due().unwrap();
	assert_eq!(wal.progress().checkpointed_through(), Some(1), "a lowered threshold must take effect");
	drop(wal);
	cleanup(path);
}

#[test]
fn a_reader_pinning_old_frames_stops_progress_at_the_last_fully_backfilled_marker() {
	let path = scratch("partial");
	let wal = WalConnection::new(open(&path), 1).unwrap();
	write(&wal, 4);
	wal.committed(1);
	let reader = open(&path);
	reader.execute_batch("BEGIN").unwrap();
	let _: i64 = reader.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap();
	write(&wal, 4);
	wal.committed(2);
	wal.checkpoint_if_due().unwrap();
	assert_eq!(wal.progress().checkpointed_through(), Some(1), "a pinned reader must hold progress at 1");
	reader.execute_batch("COMMIT").unwrap();
	wal.checkpoint_if_due().unwrap();
	assert_eq!(wal.progress().checkpointed_through(), Some(2), "a released reader must let progress reach 2");
	drop(reader);
	drop(wal);
	cleanup(path);
}

#[test]
fn new_turns_off_sqlites_own_autocheckpoint() {
	let path = scratch("autocheckpoint");
	let conn = open(&path);
	conn.pragma_update(None, "wal_autocheckpoint", 1000).unwrap();
	let wal = WalConnection::new(conn, u32::MAX).unwrap();
	let pages: i64 = wal.pragma_query_value(None, "wal_autocheckpoint", |r| r.get(0)).unwrap();
	assert_eq!(pages, 0, "the autocheckpoint pragma must read 0 once the hook owns checkpointing");
	drop(wal);
	cleanup(path);
}

#[test]
fn shutdown_covers_every_marker_and_truncates_the_wal() {
	let path = scratch("shutdown");
	let wal = WalConnection::new(open(&path), u32::MAX).unwrap();
	write(&wal, 4);
	wal.committed(7);
	assert!(wal_len(&path) > 0, "the writes must sit in the wal before shutdown");
	wal.shutdown().unwrap();
	assert_eq!(wal.progress().checkpointed_through(), Some(7), "shutdown must cover the last marker");
	assert_eq!(wal_len(&path), 0, "shutdown must truncate the wal");
	drop(wal);
	cleanup(path);
}

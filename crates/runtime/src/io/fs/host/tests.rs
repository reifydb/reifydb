// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	env,
	os::unix::fs::MetadataExt,
	process,
	sync::atomic::{AtomicU64, Ordering},
};

use super::*;

const LEN: u64 = 1024 * 1024;

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct Scratch {
	root: PathBuf,
}

impl Scratch {
	fn new() -> Self {
		let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
		let root = env::temp_dir().join(format!("reifydb-host-fs-{}-{}", process::id(), seq));
		fs::create_dir_all(&root).unwrap();
		Self {
			root,
		}
	}

	fn path(&self, name: &str) -> PathBuf {
		self.root.join(name)
	}
}

impl Drop for Scratch {
	fn drop(&mut self) {
		let _ = fs::remove_dir_all(&self.root);
	}
}

#[test]
fn test_create_preallocates_length() {
	let scratch = Scratch::new();
	let fs = HostFs::new();
	let file = fs.create(&scratch.path("seg"), 4096).unwrap();
	assert_eq!(file.len().unwrap(), 4096);
}

#[test]
fn test_pwrite_pread_roundtrip_at_offsets() {
	let scratch = Scratch::new();
	let fs = HostFs::new();
	let file = fs.create(&scratch.path("seg"), 4096).unwrap();

	for offset in [0u64, 512, 700] {
		let payload = [offset as u8; 64];
		assert_eq!(file.pwrite(offset, &payload).unwrap(), 64);
		let mut buf = [0u8; 64];
		assert_eq!(file.pread(offset, &mut buf).unwrap(), 64);
		assert_eq!(buf, payload);
	}

	assert_eq!(file.len().unwrap(), 4096);
}

#[test]
fn test_pread_past_end_is_short_not_error() {
	let scratch = Scratch::new();
	let fs = HostFs::new();
	let file = fs.create(&scratch.path("seg"), 16).unwrap();

	let mut buf = [0u8; 32];
	assert_eq!(file.pread(8, &mut buf).unwrap(), 8);
	assert_eq!(file.pread(16, &mut buf).unwrap(), 0);
	assert_eq!(file.pread(4096, &mut buf).unwrap(), 0);
}

#[test]
fn test_sync_data_succeeds() {
	let scratch = Scratch::new();
	let fs = HostFs::new();
	let file = fs.create(&scratch.path("seg"), 64).unwrap();
	file.pwrite(0, b"durable").unwrap();
	file.sync_data().unwrap();
}

#[test]
fn test_truncate_shortens_file() {
	let scratch = Scratch::new();
	let fs = HostFs::new();
	let file = fs.create(&scratch.path("seg"), 4096).unwrap();
	file.truncate(1000).unwrap();
	assert_eq!(file.len().unwrap(), 1000);
}

#[test]
fn test_rename_moves_file_and_old_path_is_gone() {
	let scratch = Scratch::new();
	let fs = HostFs::new();
	let from = scratch.path("tmp");
	let to = scratch.path("final");

	fs.create(&from, 32).unwrap();
	fs.rename(&from, &to).unwrap();

	assert_eq!(fs.open(&to).unwrap().len().unwrap(), 32);
	assert_eq!(fs.open(&from).unwrap_err(), FsError::NotFound(from.clone()));
}

#[test]
fn test_unlink_removes_file() {
	let scratch = Scratch::new();
	let fs = HostFs::new();
	let path = scratch.path("seg");

	fs.create(&path, 32).unwrap();
	fs.unlink(&path).unwrap();

	assert_eq!(fs.open(&path).unwrap_err(), FsError::NotFound(path.clone()));
}

#[test]
fn test_read_dir_returns_sorted_entries() {
	let scratch = Scratch::new();
	let fs = HostFs::new();

	for name in ["c", "a", "b"] {
		fs.create(&scratch.path(name), 0).unwrap();
	}

	let entries = fs.read_dir(&scratch.root).unwrap();
	assert_eq!(entries, vec![scratch.path("a"), scratch.path("b"), scratch.path("c")]);
}

#[test]
fn test_mkdir_creates_and_rejects_existing() {
	let scratch = Scratch::new();
	let fs = HostFs::new();
	let path = scratch.path("store");

	fs.mkdir(&path).unwrap();
	assert!(path.is_dir());
	assert_eq!(fs.mkdir(&path).unwrap_err(), FsError::AlreadyExists(path.clone()));
}

#[test]
fn test_open_missing_path_is_not_found() {
	let scratch = Scratch::new();
	let fs = HostFs::new();
	let path = scratch.path("absent");

	assert_eq!(fs.open(&path).unwrap_err(), FsError::NotFound(path.clone()));
	assert_eq!(fs.open_mut(&path).unwrap_err(), FsError::NotFound(path.clone()));
}

#[test]
fn test_create_existing_path_is_already_exists() {
	let scratch = Scratch::new();
	let fs = HostFs::new();
	let path = scratch.path("seg");

	fs.create(&path, 128).unwrap();
	assert_eq!(fs.create(&path, 128).unwrap_err(), FsError::AlreadyExists(path.clone()));
	assert_eq!(fs.open(&path).unwrap().len().unwrap(), 128);
}

#[test]
fn test_open_reads_and_open_mut_writes_same_file() {
	let scratch = Scratch::new();
	let fs = HostFs::new();
	let path = scratch.path("seg");

	fs.create(&path, 256).unwrap();

	let writer = fs.open_mut(&path).unwrap();
	assert_eq!(writer.pwrite(64, b"payload").unwrap(), 7);
	writer.sync_data().unwrap();

	let reader = fs.open(&path).unwrap();
	let mut buf = [0u8; 7];
	assert_eq!(reader.pread(64, &mut buf).unwrap(), 7);
	assert_eq!(&buf, b"payload");
	assert_eq!(reader.len().unwrap(), 256);
}

#[test]
fn a_reserve_takes_the_space_at_once() {
	// Without blocks behind the length, a full disk fails a later commit instead of the creation of its log file.
	let scratch = Scratch::new();
	for fs in [HostFs::new(), HostFs::default()] {
		let path = scratch.path("seg");
		let file = fs.create(&path, LEN).unwrap();
		file.reserve(LEN).unwrap();
		assert!(taken(&path) >= LEN, "only {} of {LEN} bytes are taken", taken(&path));
		fs.unlink(&path).unwrap();
	}
}

#[test]
fn without_reserve_a_file_has_its_length_but_takes_no_space() {
	// In memory every reserved block is zeroed at once, so a created or reopened file must skip it alike.
	let scratch = Scratch::new();
	let fs = HostFs::without_reserve();
	let path = scratch.path("seg");
	let created = fs.create(&path, LEN).unwrap();
	let reopened = fs.open_mut(&path).unwrap();
	for file in [created, reopened] {
		file.reserve(LEN).unwrap();
		assert_eq!(file.len().unwrap(), LEN);
		assert_eq!(taken(&path), 0);
	}
}

fn taken(path: &Path) -> u64 {
	fs::metadata(path).unwrap().blocks() * 512
}

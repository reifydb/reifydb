// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::panic::{AssertUnwindSafe, catch_unwind};

use super::*;
use crate::io::fs::memory::SectorState;

fn setup(hooks: Arc<dyn TestingHooks>) -> (MemoryFs, TestingFs) {
	let memory = MemoryFs::new();
	let fs = TestingFs::new(memory.clone(), hooks);
	(memory, fs)
}

fn bytes(memory: &MemoryFs, path: &str) -> Vec<u8> {
	let file = memory.open(Path::new(path)).unwrap();
	let len = file.len().unwrap() as usize;
	let mut buf = vec![0u8; len];
	file.pread(0, &mut buf).unwrap();
	buf
}

fn states(memory: &MemoryFs, path: &str) -> Vec<SectorState> {
	memory.open(Path::new(path)).unwrap().sector_states()
}

struct WriteHook(WriteOutcome);

impl TestingHooks for WriteHook {
	fn on_pwrite(&self, _file: FileId, _offset: u64, _len: usize) -> WriteOutcome {
		self.0.clone()
	}
}

struct ReadHook(ReadOutcome);

impl TestingHooks for ReadHook {
	fn on_pread(&self, _file: FileId, _offset: u64, _len: usize) -> ReadOutcome {
		self.0.clone()
	}
}

struct SyncHook(SyncOutcome);

impl TestingHooks for SyncHook {
	fn on_sync(&self, _file: FileId) -> SyncOutcome {
		self.0.clone()
	}
}

struct SyncDirHook(SyncOutcome);

impl TestingHooks for SyncDirHook {
	fn on_sync_dir(&self, _path: &Path) -> SyncOutcome {
		self.0.clone()
	}
}

struct RenameHook(MetaOutcome);

impl TestingHooks for RenameHook {
	fn on_rename(&self, _from: &Path, _to: &Path) -> MetaOutcome {
		self.0.clone()
	}
}

struct UnlinkHook(MetaOutcome);

impl TestingHooks for UnlinkHook {
	fn on_unlink(&self, _path: &Path) -> MetaOutcome {
		self.0.clone()
	}
}

struct CrashAt(u64);

impl TestingHooks for CrashAt {
	fn on_syscall(&self, call: u64) -> Continue {
		if call == self.0 {
			Continue::Crash
		} else {
			Continue::Yes
		}
	}
}

#[test]
fn land_writes_every_touched_sector() {
	let (memory, fs) = setup(Arc::new(WriteHook(WriteOutcome::Land)));
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	assert_eq!(file.pwrite(0, &[1u8; 600]).unwrap(), 600);
	assert_eq!(states(&memory, "/a"), vec![SectorState::Dirty, SectorState::Dirty]);
	assert_eq!(&bytes(&memory, "/a")[..600], &[1u8; 600]);
}

#[test]
fn torn_write_lands_only_the_masked_sectors_yet_reports_success() {
	let mut mask = SectorMask::empty(2);
	mask.set(1);
	let (memory, fs) = setup(Arc::new(WriteHook(WriteOutcome::Torn(mask))));
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	assert_eq!(file.pwrite(0, &[9u8; 1024]).unwrap(), 1024);
	let data = bytes(&memory, "/a");
	assert!(data[..512].iter().all(|byte| *byte == 0));
	assert!(data[512..].iter().all(|byte| *byte == 9));
	assert_eq!(states(&memory, "/a"), vec![SectorState::Unwritten, SectorState::Dirty]);
}

#[test]
fn corrupt_write_inverts_exactly_the_masked_sectors() {
	let mut mask = SectorMask::empty(2);
	mask.set(0);
	let (memory, fs) = setup(Arc::new(WriteHook(WriteOutcome::Corrupt(mask))));
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	assert_eq!(file.pwrite(0, &[0x0Fu8; 1024]).unwrap(), 1024);
	let data = bytes(&memory, "/a");
	assert!(data[..512].iter().all(|byte| *byte == 0xF0));
	assert!(data[512..].iter().all(|byte| *byte == 0x0F));
	assert_eq!(states(&memory, "/a"), vec![SectorState::Dirty, SectorState::Dirty]);
}

#[test]
fn misdirected_write_lands_at_the_shifted_offset() {
	let (memory, fs) = setup(Arc::new(WriteHook(WriteOutcome::Misdirected(512))));
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	assert_eq!(file.pwrite(0, &[7u8; 512]).unwrap(), 512);
	let data = bytes(&memory, "/a");
	assert!(data[..512].iter().all(|byte| *byte == 0));
	assert!(data[512..].iter().all(|byte| *byte == 7));
}

#[test]
fn misdirected_write_saturates_at_zero() {
	let (memory, fs) = setup(Arc::new(WriteHook(WriteOutcome::Misdirected(-4096))));
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	assert_eq!(file.pwrite(512, &[7u8; 8]).unwrap(), 8);
	assert_eq!(&bytes(&memory, "/a")[..8], &[7u8; 8]);
}

#[test]
fn lost_write_changes_nothing_but_reports_success() {
	let (memory, fs) = setup(Arc::new(WriteHook(WriteOutcome::Lost)));
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	assert_eq!(file.pwrite(0, &[3u8; 1024]).unwrap(), 1024);
	assert_eq!(bytes(&memory, "/a"), vec![0u8; 1024]);
	assert_eq!(states(&memory, "/a"), vec![SectorState::Unwritten; 2]);
}

#[test]
fn short_write_lands_a_prefix_and_reports_it() {
	let (memory, fs) = setup(Arc::new(WriteHook(WriteOutcome::Short(600))));
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	assert_eq!(file.pwrite(0, &[5u8; 1024]).unwrap(), 600);
	let data = bytes(&memory, "/a");
	assert!(data[..600].iter().all(|byte| *byte == 5));
	assert!(data[600..].iter().all(|byte| *byte == 0));
}

#[test]
fn write_error_reaches_the_caller_untouched() {
	let error = FsError::NoSpace(PathBuf::from("/a"));
	let (memory, fs) = setup(Arc::new(WriteHook(WriteOutcome::Err(error.clone()))));
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	assert_eq!(file.pwrite(0, &[5u8; 8]).err(), Some(error));
	assert_eq!(bytes(&memory, "/a"), vec![0u8; 1024]);
}

#[test]
fn clean_read_returns_the_stored_bytes() {
	let (_memory, fs) = setup(Arc::new(ReadHook(ReadOutcome::Clean)));
	let file = fs.create(Path::new("/a"), 16).unwrap();
	file.pwrite(0, &[1, 2, 3, 4]).unwrap();
	let mut buf = [0u8; 4];
	assert_eq!(file.pread(0, &mut buf).unwrap(), 4);
	assert_eq!(buf, [1, 2, 3, 4]);
}

#[test]
fn corrupt_read_inverts_the_masked_sectors_without_touching_the_file() {
	let mut mask = SectorMask::empty(1);
	mask.set(0);
	let (memory, fs) = setup(Arc::new(ReadHook(ReadOutcome::Corrupt(mask))));
	let file = fs.create(Path::new("/a"), 512).unwrap();
	file.pwrite(0, &[0x0Fu8; 512]).unwrap();
	let mut buf = [0u8; 512];
	assert_eq!(file.pread(0, &mut buf).unwrap(), 512);
	assert!(buf.iter().all(|byte| *byte == 0xF0));
	assert!(bytes(&memory, "/a").iter().all(|byte| *byte == 0x0F));
}

#[test]
fn misdirected_read_returns_another_offset() {
	let (_memory, fs) = setup(Arc::new(ReadHook(ReadOutcome::Misdirected(512))));
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	file.pwrite(512, &[6u8; 512]).unwrap();
	let mut buf = [0u8; 4];
	assert_eq!(file.pread(0, &mut buf).unwrap(), 4);
	assert_eq!(buf, [6u8; 4]);
}

#[test]
fn short_read_fills_only_a_prefix() {
	let (_memory, fs) = setup(Arc::new(ReadHook(ReadOutcome::Short(2))));
	let file = fs.create(Path::new("/a"), 8).unwrap();
	file.pwrite(0, &[1, 2, 3, 4, 5, 6, 7, 8]).unwrap();
	let mut buf = [0u8; 8];
	assert_eq!(file.pread(0, &mut buf).unwrap(), 2);
	assert_eq!(buf, [1, 2, 0, 0, 0, 0, 0, 0]);
}

#[test]
fn read_error_reaches_the_caller_untouched() {
	let error = FsError::Io {
		path: PathBuf::from("/a"),
		message: "bad sector".to_string(),
	};
	let (_memory, fs) = setup(Arc::new(ReadHook(ReadOutcome::Err(error.clone()))));
	let file = fs.create(Path::new("/a"), 8).unwrap();
	let mut buf = [0u8; 8];
	assert_eq!(file.pread(0, &mut buf).err(), Some(error));
}

#[test]
fn honest_sync_promotes_every_dirty_sector() {
	let (memory, fs) = setup(Arc::new(SyncHook(SyncOutcome::Honest)));
	let file = fs.create(Path::new("/a"), 512).unwrap();
	file.pwrite(0, &[1u8; 512]).unwrap();
	file.sync_data().unwrap();
	assert_eq!(states(&memory, "/a"), vec![SectorState::Durable]);
}

#[test]
fn lying_sync_reports_success_and_promotes_nothing() {
	let (memory, fs) = setup(Arc::new(SyncHook(SyncOutcome::Lying)));
	let file = fs.create(Path::new("/a"), 512).unwrap();
	file.pwrite(0, &[1u8; 512]).unwrap();
	assert_eq!(file.sync_data(), Ok(()));
	assert_eq!(states(&memory, "/a"), vec![SectorState::Dirty]);
}

#[test]
fn sync_error_leaves_the_sectors_dirty() {
	let error = FsError::Io {
		path: PathBuf::from("/a"),
		message: "eio".to_string(),
	};
	let (memory, fs) = setup(Arc::new(SyncHook(SyncOutcome::Err(error.clone()))));
	let file = fs.create(Path::new("/a"), 512).unwrap();
	file.pwrite(0, &[1u8; 512]).unwrap();
	assert_eq!(file.sync_data().err(), Some(error));
	assert_eq!(states(&memory, "/a"), vec![SectorState::Dirty]);
}

#[test]
fn lying_sync_dir_reports_success_and_a_crash_drops_the_dir() {
	let (memory, fs) = setup(Arc::new(SyncDirHook(SyncOutcome::Lying)));
	fs.mkdir(Path::new("/d")).unwrap();
	fs.create(Path::new("/d/f"), 8).unwrap();
	assert_eq!(fs.sync_dir(Path::new("/")), Ok(()));
	fs.crash();
	assert!(memory.read_dir(Path::new("/")).unwrap().is_empty(), "a dir whose parent sync lied must not survive");
}

#[test]
fn sync_dir_error_reaches_the_caller_and_the_dir_stays_dirty() {
	let error = FsError::Io {
		path: PathBuf::from("/"),
		message: "eio".to_string(),
	};
	let (memory, fs) = setup(Arc::new(SyncDirHook(SyncOutcome::Err(error.clone()))));
	fs.mkdir(Path::new("/d")).unwrap();
	assert_eq!(fs.sync_dir(Path::new("/")).err(), Some(error));
	fs.crash();
	assert!(memory.read_dir(Path::new("/")).unwrap().is_empty(), "a dir whose parent sync failed must not survive");
}

#[test]
fn durable_rename_survives_a_crash() {
	let (memory, fs) = setup(Arc::new(RenameHook(MetaOutcome::Durable)));
	fs.create(Path::new("/a"), 8).unwrap();
	fs.rename(Path::new("/a"), Path::new("/b")).unwrap();
	fs.crash();
	assert!(memory.open(Path::new("/b")).is_ok());
	assert!(memory.open(Path::new("/a")).is_err());
}

#[test]
fn not_durable_rename_is_undone_by_a_crash() {
	let (memory, fs) = setup(Arc::new(RenameHook(MetaOutcome::NotDurable)));
	fs.create(Path::new("/a"), 8).unwrap();
	fs.rename(Path::new("/a"), Path::new("/b")).unwrap();
	assert!(memory.open(Path::new("/b")).is_ok());
	fs.crash();
	assert!(memory.open(Path::new("/a")).is_ok());
	assert!(memory.open(Path::new("/b")).is_err());
}

#[test]
fn rename_error_leaves_both_names_as_they_were() {
	let error = FsError::Io {
		path: PathBuf::from("/a"),
		message: "eio".to_string(),
	};
	let (memory, fs) = setup(Arc::new(RenameHook(MetaOutcome::Err(error.clone()))));
	fs.create(Path::new("/a"), 8).unwrap();
	assert_eq!(fs.rename(Path::new("/a"), Path::new("/b")).err(), Some(error));
	assert!(memory.open(Path::new("/a")).is_ok());
	assert!(memory.open(Path::new("/b")).is_err());
}

#[test]
fn durable_unlink_survives_a_crash() {
	let (memory, fs) = setup(Arc::new(UnlinkHook(MetaOutcome::Durable)));
	fs.create(Path::new("/a"), 8).unwrap();
	fs.unlink(Path::new("/a")).unwrap();
	fs.crash();
	assert!(memory.open(Path::new("/a")).is_err());
}

#[test]
fn not_durable_unlink_comes_back_with_its_contents() {
	let (memory, fs) = setup(Arc::new(UnlinkHook(MetaOutcome::NotDurable)));
	let file = fs.create(Path::new("/a"), 512).unwrap();
	file.pwrite(0, &[2u8; 512]).unwrap();
	file.sync_data().unwrap();
	fs.unlink(Path::new("/a")).unwrap();
	assert!(memory.open(Path::new("/a")).is_err());
	fs.crash();
	assert_eq!(bytes(&memory, "/a"), vec![2u8; 512]);
	assert_eq!(states(&memory, "/a"), vec![SectorState::Durable]);
}

#[test]
fn unlink_error_leaves_the_file_in_place() {
	let error = FsError::Io {
		path: PathBuf::from("/a"),
		message: "eio".to_string(),
	};
	let (memory, fs) = setup(Arc::new(UnlinkHook(MetaOutcome::Err(error.clone()))));
	fs.create(Path::new("/a"), 8).unwrap();
	assert_eq!(fs.unlink(Path::new("/a")).err(), Some(error));
	assert!(memory.open(Path::new("/a")).is_ok());
}

#[test]
fn every_operation_advances_one_shared_syscall_counter() {
	let (_memory, fs) = setup(Arc::new(NoFaults));
	assert_eq!(fs.calls(), 0);
	fs.mkdir(Path::new("/d")).unwrap();
	let file = fs.create(Path::new("/d/a"), 8).unwrap();
	file.pwrite(0, &[1u8; 8]).unwrap();
	file.sync_data().unwrap();
	file.len().unwrap();
	file.truncate(4).unwrap();
	let mut buf = [0u8; 4];
	file.pread(0, &mut buf).unwrap();
	fs.read_dir(Path::new("/d")).unwrap();
	fs.sync_dir(Path::new("/d")).unwrap();
	fs.open(Path::new("/d/a")).unwrap();
	fs.open_mut(Path::new("/d/a")).unwrap();
	fs.rename(Path::new("/d/a"), Path::new("/d/b")).unwrap();
	fs.unlink(Path::new("/d/b")).unwrap();
	assert_eq!(fs.calls(), 13);
}

#[test]
fn the_syscall_hook_crashes_at_an_exact_call_number() {
	let (memory, fs) = setup(Arc::new(CrashAt(3)));
	let file = fs.create(Path::new("/a"), 512).unwrap();
	file.pwrite(0, &[8u8; 512]).unwrap();
	let panicked = catch_unwind(AssertUnwindSafe(|| file.pwrite(0, &[9u8; 512])));
	assert!(panicked.is_err());
	assert_eq!(fs.calls(), 3);
	assert_eq!(bytes(&memory, "/a"), vec![0u8; 512]);
	assert_eq!(states(&memory, "/a"), vec![SectorState::Unwritten]);
}

#[test]
fn write_then_sync_then_crash_keeps_the_data() {
	let (memory, fs) = setup(Arc::new(NoFaults));
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	file.pwrite(0, &[4u8; 1024]).unwrap();
	file.sync_data().unwrap();
	fs.crash();
	assert_eq!(bytes(&memory, "/a"), vec![4u8; 1024]);
	assert_eq!(states(&memory, "/a"), vec![SectorState::Durable; 2]);
}

#[test]
fn write_then_crash_without_a_sync_loses_the_data() {
	let (memory, fs) = setup(Arc::new(NoFaults));
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	file.pwrite(0, &[4u8; 1024]).unwrap();
	fs.crash();
	assert_eq!(bytes(&memory, "/a"), vec![0u8; 1024]);
	assert_eq!(states(&memory, "/a"), vec![SectorState::Unwritten; 2]);
}

#[test]
fn a_lying_sync_loses_data_the_caller_was_told_was_safe() {
	let (memory, fs) = setup(Arc::new(SyncHook(SyncOutcome::Lying)));
	let file = fs.create(Path::new("/a"), 1024).unwrap();
	file.pwrite(0, &[4u8; 1024]).unwrap();
	assert_eq!(file.sync_data(), Ok(()));
	fs.crash();
	assert_eq!(bytes(&memory, "/a"), vec![0u8; 1024]);
	assert_eq!(states(&memory, "/a"), vec![SectorState::Unwritten; 2]);
}

#[test]
fn no_faults_is_byte_for_byte_identical_to_a_bare_memory_fs() {
	fn drive<F: Pread + Pwrite + SyncData + Truncate + Len>(file: &F) {
		file.pwrite(0, &[1u8; 100]).unwrap();
		file.pwrite(700, &[2u8; 50]).unwrap();
		file.sync_data().unwrap();
		file.pwrite(300, &[3u8; 10]).unwrap();
		file.truncate(900).unwrap();
		file.pwrite(890, &[4u8; 20]).unwrap();
	}

	let bare = MemoryFs::new();
	drive(&bare.create(Path::new("/a"), 1024).unwrap());

	let (memory, fs) = setup(Arc::new(NoFaults));
	drive(&fs.create(Path::new("/a"), 1024).unwrap());

	assert_eq!(bytes(&memory, "/a"), bytes(&bare, "/a"));
	assert_eq!(states(&memory, "/a"), states(&bare, "/a"));
	assert_eq!(
		memory.open(Path::new("/a")).unwrap().len().unwrap(),
		bare.open(Path::new("/a")).unwrap().len().unwrap()
	);
}

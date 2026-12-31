// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	path::{Path, PathBuf},
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use crate::{
	io::fs::{
		Create, Filesystem, FsError, Len, Mkdir, Open, OpenMut, Pread, Pwrite, ReadDir, RemoveDir, Rename,
		SyncData, SyncDir, Truncate, Unlink,
		memory::{MemoryFile, MemoryFileMut, MemoryFileState, MemoryFs, SectorMask, sector_span},
	},
	sync::mutex::Mutex,
};

mod reserve;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FileId(pub u64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOutcome {
	Land,
	Torn(SectorMask),
	Corrupt(SectorMask),
	Misdirected(i64),
	Lost,
	Short(usize),
	Err(FsError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadOutcome {
	Clean,
	Corrupt(SectorMask),
	Misdirected(i64),
	Short(usize),
	Err(FsError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncOutcome {
	Honest,
	Lying,
	Err(FsError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenOutcome {
	Honest,
	Err(FsError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetaOutcome {
	Durable,
	NotDurable,
	Err(FsError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Continue {
	Yes,
	Crash,
}

pub trait TestingHooks: Send + Sync {
	fn on_pwrite(&self, _file: FileId, _offset: u64, _len: usize) -> WriteOutcome {
		WriteOutcome::Land
	}

	fn on_pread(&self, _file: FileId, _offset: u64, _len: usize) -> ReadOutcome {
		ReadOutcome::Clean
	}

	fn on_sync(&self, _file: FileId) -> SyncOutcome {
		SyncOutcome::Honest
	}

	fn on_sync_dir(&self, _path: &Path) -> SyncOutcome {
		SyncOutcome::Honest
	}

	fn on_open(&self, _path: &Path) -> OpenOutcome {
		OpenOutcome::Honest
	}

	fn on_open_mut(&self, _path: &Path) -> OpenOutcome {
		OpenOutcome::Honest
	}

	fn on_create(&self, _path: &Path) {}

	fn on_reserve(&self, _file: FileId, _len: u64) {}

	fn on_rename(&self, _from: &Path, _to: &Path) -> MetaOutcome {
		MetaOutcome::Durable
	}

	fn on_unlink(&self, _path: &Path) -> MetaOutcome {
		MetaOutcome::Durable
	}

	fn on_syscall(&self, _call: u64) -> Continue {
		Continue::Yes
	}
}

pub struct NoFaults;

impl TestingHooks for NoFaults {}

enum Undo {
	Rename {
		from: PathBuf,
		to: PathBuf,
	},
	Unlink {
		path: PathBuf,
		state: Arc<MemoryFileState>,
	},
}

struct Inner {
	inner: MemoryFs,
	hooks: Arc<dyn TestingHooks>,
	calls: AtomicU64,
	next_file_id: AtomicU64,
	undone: Mutex<Vec<Undo>>,
}

impl Inner {
	fn syscall(&self) {
		let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
		if self.hooks.on_syscall(call) == Continue::Crash {
			self.crash();
			panic!("simulated crash at syscall {call}");
		}
	}

	fn next_id(&self) -> FileId {
		FileId(self.next_file_id.fetch_add(1, Ordering::SeqCst))
	}

	fn settle(&self, dir: &Path) {
		self.undone.lock().retain(|undo| match undo {
			Undo::Rename {
				to,
				..
			} => to.parent() != Some(dir),
			Undo::Unlink {
				path,
				..
			} => path.parent() != Some(dir),
		});
	}

	fn crash(&self) {
		let undone: Vec<Undo> = self.undone.lock().drain(..).collect();
		for undo in undone.into_iter().rev() {
			match undo {
				Undo::Rename {
					from,
					to,
				} => {
					if let Ok(state) = self.inner.detach(&to) {
						self.inner.attach(&from, state);
					}
				}
				Undo::Unlink {
					path,
					state,
				} => self.inner.attach(&path, state),
			}
		}
		self.inner.crash();
	}
}

fn shift_offset(offset: u64, shift: i64) -> u64 {
	if shift >= 0 {
		offset.saturating_add(shift as u64)
	} else {
		offset.saturating_sub(shift.unsigned_abs())
	}
}

fn full_mask(offset: u64, len: usize, sector_bytes: usize) -> SectorMask {
	SectorMask::full(sector_span(offset, len, sector_bytes))
}

fn invert_masked(offset: u64, buf: &mut [u8], mask: &SectorMask, sector_bytes: usize) {
	let offset = offset as usize;
	let end = offset + buf.len();
	let first = offset / sector_bytes;
	for index in 0..mask.sectors() {
		if !mask.is_set(index) {
			continue;
		}
		let sector = first + index;
		let lo = (sector * sector_bytes).max(offset);
		let hi = (sector * sector_bytes + sector_bytes).min(end);
		if lo >= hi {
			continue;
		}
		for byte in &mut buf[lo - offset..hi - offset] {
			*byte = !*byte;
		}
	}
}

trait Sectored: Pread {
	fn sector_bytes(&self) -> usize;
}

impl Sectored for MemoryFile {
	fn sector_bytes(&self) -> usize {
		MemoryFile::sector_bytes(self)
	}
}

impl Sectored for MemoryFileMut {
	fn sector_bytes(&self) -> usize {
		MemoryFileMut::sector_bytes(self)
	}
}

fn hooked_pread<F: Sectored>(
	inner: &Inner,
	id: FileId,
	file: &F,
	offset: u64,
	buf: &mut [u8],
) -> Result<usize, FsError> {
	match inner.hooks.on_pread(id, offset, buf.len()) {
		ReadOutcome::Clean => file.pread(offset, buf),
		ReadOutcome::Corrupt(mask) => {
			let read = file.pread(offset, buf)?;
			invert_masked(offset, &mut buf[..read], &mask, file.sector_bytes());
			Ok(read)
		}
		ReadOutcome::Misdirected(shift) => file.pread(shift_offset(offset, shift), buf),
		ReadOutcome::Short(short) => {
			let short = short.min(buf.len());
			file.pread(offset, &mut buf[..short])?;
			Ok(short)
		}
		ReadOutcome::Err(error) => Err(error),
	}
}

#[derive(Clone)]
pub struct TestingFs(Arc<Inner>);

impl TestingFs {
	pub fn new(inner: MemoryFs, hooks: Arc<dyn TestingHooks>) -> Self {
		Self(Arc::new(Inner {
			inner,
			hooks,
			calls: AtomicU64::new(0),
			next_file_id: AtomicU64::new(0),
			undone: Mutex::new(Vec::new()),
		}))
	}

	pub fn calls(&self) -> u64 {
		self.0.calls.load(Ordering::SeqCst)
	}

	pub fn crash(&self) {
		self.0.crash();
	}
}

pub struct TestingFile {
	id: FileId,
	inner: MemoryFile,
	fs: Arc<Inner>,
}

pub struct TestingFileMut {
	id: FileId,
	inner: MemoryFileMut,
	fs: Arc<Inner>,
}

impl Filesystem for TestingFs {
	type File = TestingFile;
	type FileMut = TestingFileMut;
}

impl Mkdir for TestingFs {
	fn mkdir(&self, path: &Path) -> Result<(), FsError> {
		self.0.syscall();
		self.0.inner.mkdir(path)
	}
}

impl Create for TestingFs {
	fn create(&self, path: &Path, len: u64) -> Result<TestingFileMut, FsError> {
		self.0.syscall();
		let inner = self.0.inner.create(path, len)?;
		self.0.hooks.on_create(path);
		Ok(TestingFileMut {
			id: self.0.next_id(),
			inner,
			fs: Arc::clone(&self.0),
		})
	}
}

impl Open for TestingFs {
	fn open(&self, path: &Path) -> Result<TestingFile, FsError> {
		self.0.syscall();
		if let OpenOutcome::Err(error) = self.0.hooks.on_open(path) {
			return Err(error);
		}
		let inner = self.0.inner.open(path)?;
		Ok(TestingFile {
			id: self.0.next_id(),
			inner,
			fs: Arc::clone(&self.0),
		})
	}
}

impl OpenMut for TestingFs {
	fn open_mut(&self, path: &Path) -> Result<TestingFileMut, FsError> {
		self.0.syscall();
		if let OpenOutcome::Err(error) = self.0.hooks.on_open_mut(path) {
			return Err(error);
		}
		let inner = self.0.inner.open_mut(path)?;
		Ok(TestingFileMut {
			id: self.0.next_id(),
			inner,
			fs: Arc::clone(&self.0),
		})
	}
}

impl ReadDir for TestingFs {
	fn read_dir(&self, path: &Path) -> Result<Vec<PathBuf>, FsError> {
		self.0.syscall();
		self.0.inner.read_dir(path)
	}
}

impl Rename for TestingFs {
	fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
		self.0.syscall();
		match self.0.hooks.on_rename(from, to) {
			MetaOutcome::Durable => self.0.inner.rename(from, to),
			MetaOutcome::NotDurable => {
				self.0.inner.rename(from, to)?;
				self.0.undone.lock().push(Undo::Rename {
					from: from.to_path_buf(),
					to: to.to_path_buf(),
				});
				Ok(())
			}
			MetaOutcome::Err(error) => Err(error),
		}
	}
}

impl Unlink for TestingFs {
	fn unlink(&self, path: &Path) -> Result<(), FsError> {
		self.0.syscall();
		match self.0.hooks.on_unlink(path) {
			MetaOutcome::Durable => self.0.inner.unlink(path),
			MetaOutcome::NotDurable => {
				let state = self.0.inner.detach(path)?;
				self.0.undone.lock().push(Undo::Unlink {
					path: path.to_path_buf(),
					state,
				});
				Ok(())
			}
			MetaOutcome::Err(error) => Err(error),
		}
	}
}

impl RemoveDir for TestingFs {
	fn remove_dir(&self, path: &Path) -> Result<(), FsError> {
		self.0.syscall();
		self.0.inner.remove_dir(path)
	}
}

impl SyncDir for TestingFs {
	fn sync_dir(&self, path: &Path) -> Result<(), FsError> {
		self.0.syscall();
		match self.0.hooks.on_sync_dir(path) {
			SyncOutcome::Honest => {
				self.0.inner.sync_dir(path)?;
				self.0.settle(path);
				Ok(())
			}
			SyncOutcome::Lying => Ok(()),
			SyncOutcome::Err(error) => Err(error),
		}
	}
}

impl Pread for TestingFile {
	fn pread(&self, offset: u64, buf: &mut [u8]) -> Result<usize, FsError> {
		self.fs.syscall();
		hooked_pread(&self.fs, self.id, &self.inner, offset, buf)
	}
}

impl Len for TestingFile {
	fn len(&self) -> Result<u64, FsError> {
		self.fs.syscall();
		self.inner.len()
	}
}

impl Pread for TestingFileMut {
	fn pread(&self, offset: u64, buf: &mut [u8]) -> Result<usize, FsError> {
		self.fs.syscall();
		hooked_pread(&self.fs, self.id, &self.inner, offset, buf)
	}
}

impl Pwrite for TestingFileMut {
	fn pwrite(&self, offset: u64, buf: &[u8]) -> Result<usize, FsError> {
		self.fs.syscall();
		let sector_bytes = self.inner.sector_bytes();
		match self.fs.hooks.on_pwrite(self.id, offset, buf.len()) {
			WriteOutcome::Land => {
				self.inner.write_masked(offset, buf, &full_mask(offset, buf.len(), sector_bytes))
			}
			WriteOutcome::Torn(mask) => {
				self.inner.write_masked(offset, buf, &mask)?;
				Ok(buf.len())
			}
			WriteOutcome::Corrupt(mask) => {
				let mut corrupted = buf.to_vec();
				invert_masked(offset, &mut corrupted, &mask, sector_bytes);
				self.inner.write_masked(
					offset,
					&corrupted,
					&full_mask(offset, corrupted.len(), sector_bytes),
				)
			}
			WriteOutcome::Misdirected(shift) => {
				let target = shift_offset(offset, shift);
				self.inner.write_masked(target, buf, &full_mask(target, buf.len(), sector_bytes))?;
				Ok(buf.len())
			}
			WriteOutcome::Lost => Ok(buf.len()),
			WriteOutcome::Short(short) => {
				let short = short.min(buf.len());
				self.inner.write_masked(
					offset,
					&buf[..short],
					&full_mask(offset, short, sector_bytes),
				)?;
				Ok(short)
			}
			WriteOutcome::Err(error) => Err(error),
		}
	}
}

impl SyncData for TestingFileMut {
	fn sync_data(&self) -> Result<(), FsError> {
		self.fs.syscall();
		match self.fs.hooks.on_sync(self.id) {
			SyncOutcome::Honest => self.inner.sync_data(),
			SyncOutcome::Lying => Ok(()),
			SyncOutcome::Err(error) => Err(error),
		}
	}
}

impl Truncate for TestingFileMut {
	fn truncate(&self, len: u64) -> Result<(), FsError> {
		self.fs.syscall();
		self.inner.truncate(len)
	}
}

impl Len for TestingFileMut {
	fn len(&self) -> Result<u64, FsError> {
		self.fs.syscall();
		self.inner.len()
	}
}

#[cfg(test)]
mod tests;

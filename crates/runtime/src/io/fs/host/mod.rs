// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fs,
	fs::{File, OpenOptions},
	io,
	os::{fd::AsRawFd, unix::fs::FileExt},
	path::{Path, PathBuf},
};

use libc::{fallocate, off_t};

use crate::io::fs::{
	Create, Filesystem, FsError, Len, Mkdir, Open, OpenMut, Pread, Pwrite, ReadDir, RemoveDir, Rename, Reserve,
	SyncData, SyncDir, Truncate, Unlink,
};

#[derive(Debug, Clone)]
pub struct HostFs {
	reserve: bool,
}

impl HostFs {
	pub fn new() -> Self {
		Self {
			reserve: true,
		}
	}

	pub fn without_reserve() -> Self {
		Self {
			reserve: false,
		}
	}
}

impl Default for HostFs {
	fn default() -> Self {
		Self::new()
	}
}

#[derive(Debug)]
pub struct HostFile {
	path: PathBuf,
	file: File,
}

#[derive(Debug)]
pub struct HostFileMut {
	path: PathBuf,
	file: File,
	reserve: bool,
}

impl Filesystem for HostFs {
	type File = HostFile;
	type FileMut = HostFileMut;
}

impl Mkdir for HostFs {
	fn mkdir(&self, path: &Path) -> Result<(), FsError> {
		fs::create_dir(path).map_err(|err| FsError::from_io(path, err))
	}
}

impl Create for HostFs {
	fn create(&self, path: &Path, len: u64) -> Result<HostFileMut, FsError> {
		let file = OpenOptions::new()
			.create_new(true)
			.read(true)
			.write(true)
			.open(path)
			.map_err(|err| FsError::from_io(path, err))?;
		file.set_len(len).map_err(|err| FsError::from_io(path, err))?;
		Ok(HostFileMut {
			path: path.to_path_buf(),
			file,
			reserve: self.reserve,
		})
	}
}

impl Open for HostFs {
	fn open(&self, path: &Path) -> Result<HostFile, FsError> {
		let file = OpenOptions::new().read(true).open(path).map_err(|err| FsError::from_io(path, err))?;
		Ok(HostFile {
			path: path.to_path_buf(),
			file,
		})
	}
}

impl OpenMut for HostFs {
	fn open_mut(&self, path: &Path) -> Result<HostFileMut, FsError> {
		let file = OpenOptions::new()
			.read(true)
			.write(true)
			.open(path)
			.map_err(|err| FsError::from_io(path, err))?;
		Ok(HostFileMut {
			path: path.to_path_buf(),
			file,
			reserve: self.reserve,
		})
	}
}

impl ReadDir for HostFs {
	fn read_dir(&self, path: &Path) -> Result<Vec<PathBuf>, FsError> {
		let mut entries = Vec::new();
		for entry in fs::read_dir(path).map_err(|err| FsError::from_io(path, err))? {
			let entry = entry.map_err(|err| FsError::from_io(path, err))?;
			entries.push(entry.path());
		}
		entries.sort();
		Ok(entries)
	}
}

impl Rename for HostFs {
	fn rename(&self, from: &Path, to: &Path) -> Result<(), FsError> {
		fs::rename(from, to).map_err(|err| FsError::from_io(from, err))
	}
}

impl Unlink for HostFs {
	fn unlink(&self, path: &Path) -> Result<(), FsError> {
		fs::remove_file(path).map_err(|err| FsError::from_io(path, err))
	}
}

impl RemoveDir for HostFs {
	fn remove_dir(&self, path: &Path) -> Result<(), FsError> {
		fs::remove_dir_all(path).map_err(|err| FsError::from_io(path, err))
	}
}

impl SyncDir for HostFs {
	fn sync_dir(&self, path: &Path) -> Result<(), FsError> {
		File::open(path).and_then(|dir| dir.sync_all()).map_err(|err| FsError::from_io(path, err))
	}
}

impl Pread for HostFile {
	fn pread(&self, offset: u64, buf: &mut [u8]) -> Result<usize, FsError> {
		self.file.read_at(buf, offset).map_err(|err| FsError::from_io(&self.path, err))
	}
}

impl Len for HostFile {
	fn len(&self) -> Result<u64, FsError> {
		self.file.metadata().map(|meta| meta.len()).map_err(|err| FsError::from_io(&self.path, err))
	}
}

impl Pread for HostFileMut {
	fn pread(&self, offset: u64, buf: &mut [u8]) -> Result<usize, FsError> {
		self.file.read_at(buf, offset).map_err(|err| FsError::from_io(&self.path, err))
	}
}

impl Pwrite for HostFileMut {
	fn pwrite(&self, offset: u64, buf: &[u8]) -> Result<usize, FsError> {
		self.file.write_at(buf, offset).map_err(|err| FsError::from_io(&self.path, err))
	}
}

impl SyncData for HostFileMut {
	fn sync_data(&self) -> Result<(), FsError> {
		self.file.sync_data().map_err(|err| FsError::from_io(&self.path, err))
	}
}

impl Truncate for HostFileMut {
	fn truncate(&self, len: u64) -> Result<(), FsError> {
		self.file.set_len(len).map_err(|err| FsError::from_io(&self.path, err))
	}
}

impl Reserve for HostFileMut {
	fn reserve(&self, len: u64) -> Result<(), FsError> {
		if !self.reserve || len == 0 {
			return Ok(());
		}
		loop {
			// SAFETY: the descriptor belongs to self.file, which stays open for the whole call
			if unsafe { fallocate(self.file.as_raw_fd(), 0, 0, len as off_t) } == 0 {
				return Ok(());
			}
			let error = io::Error::last_os_error();
			if error.kind() != io::ErrorKind::Interrupted {
				return Err(FsError::from_io(&self.path, error));
			}
		}
	}
}

impl Len for HostFileMut {
	fn len(&self) -> Result<u64, FsError> {
		self.file.metadata().map(|meta| meta.len()).map_err(|err| FsError::from_io(&self.path, err))
	}
}

#[cfg(test)]
mod tests;

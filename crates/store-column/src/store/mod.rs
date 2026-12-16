// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ffi::OsStr, path::PathBuf};

#[cfg(reifydb_target = "host")]
use reifydb_runtime::io::fs::host::HostFs;
use reifydb_runtime::io::fs::{
	Create, File, Filesystem, Fs, FsError, Mkdir, Open, OpenMut, ReadDir, SyncData, SyncDir, Truncate, Unlink,
	memory::MemoryFs,
};
use reifydb_value::error::ValueError;
use vortex_session::VortexSession;

#[cfg(feature = "testing")]
use crate::testing::TestingColumnStore;
use crate::{
	block::BlockData,
	device::{BlockFileKey, Device, ListBlocks, OpenBlock, RemoveBlock, WriteBlock},
	error::{self, fs},
	persist::{BlockHandle, serialize_block, write_all},
	session::new_session,
};

#[derive(Clone)]
pub struct FsColumnStore<F: Filesystem> {
	fs: F,
	root: PathBuf,
	session: VortexSession,
}

impl<F: Filesystem + Mkdir + SyncDir> FsColumnStore<F> {
	pub fn new(fs: F, root: PathBuf) -> Result<Self, ValueError> {
		match fs.mkdir(&root) {
			Ok(()) => {
				if let Some(parent) = root.parent() {
					fs.sync_dir(parent).map_err(|source| error::fs("new").into_error(source))?;
				}
			}
			Err(FsError::AlreadyExists(_)) => {}
			Err(err) => return Err(error::fs("new").into_error(err)),
		}
		Ok(Self {
			fs,
			root,
			session: new_session(),
		})
	}
}

impl<F: Filesystem> FsColumnStore<F> {
	pub fn session(&self) -> &VortexSession {
		&self.session
	}

	fn dir(&self, key: &BlockFileKey) -> PathBuf {
		self.root.join(key.dir.to_string())
	}

	fn path(&self, key: &BlockFileKey) -> PathBuf {
		self.dir(key).join(format!("{:020}.borg", key.name))
	}
}

impl<F: Filesystem + Send + Sync + 'static> Device for FsColumnStore<F> {}

impl<F> WriteBlock for FsColumnStore<F>
where
	F: Filesystem + Create + Mkdir + OpenMut + SyncDir + Send + Sync + 'static,
{
	fn write(&self, key: &BlockFileKey, data: &BlockData) -> Result<(), ValueError> {
		let bytes = serialize_block(data, &self.session)?;
		let dir = self.dir(key);
		match self.fs.mkdir(&dir) {
			Ok(()) => self.fs.sync_dir(&self.root).map_err(|error| fs("write").into_error(error))?,
			Err(FsError::AlreadyExists(_)) => {}
			Err(err) => return Err(fs("write").into_error(err)),
		}
		let path = self.path(key);
		let len = bytes.len() as u64;
		let (file, new) = match self.fs.create(&path, len) {
			Ok(file) => (file, true),
			Err(FsError::AlreadyExists(_)) => {
				let file = self.fs.open_mut(&path).map_err(|error| fs("write").into_error(error))?;
				file.truncate(len).map_err(|error| fs("write").into_error(error))?;
				(file, false)
			}
			Err(err) => return Err(fs("write").into_error(err)),
		};
		write_all(&file, &path, 0, &bytes).map_err(|error| fs("write").into_error(error))?;
		file.sync_data().map_err(|error| fs("write").into_error(error))?;
		if new {
			self.fs.sync_dir(&dir).map_err(|error| fs("write").into_error(error))?;
		}
		Ok(())
	}
}

impl<F: Filesystem + Open + Send + Sync + 'static> OpenBlock for FsColumnStore<F> {
	type File = F::File;

	fn open(&self, key: &BlockFileKey) -> Result<Option<BlockHandle<F::File>>, ValueError> {
		let file = match self.fs.open(&self.path(key)) {
			Ok(file) => file,
			Err(FsError::NotFound(_)) => return Ok(None),
			Err(err) => return Err(fs("open").into_error(err)),
		};
		BlockHandle::open(file, self.session.clone()).map(Some)
	}
}

impl<F: Filesystem + Unlink + Send + Sync + 'static> RemoveBlock for FsColumnStore<F> {
	fn remove(&self, key: &BlockFileKey) -> Result<(), ValueError> {
		self.fs.unlink(&self.path(key)).map_err(|error| fs("remove").into_error(error))
	}
}

impl<F: Filesystem + ReadDir + Send + Sync + 'static> ListBlocks for FsColumnStore<F> {
	fn list(&self) -> Result<Vec<BlockFileKey>, ValueError> {
		let mut keys = Vec::new();
		for dir_path in self.fs.read_dir(&self.root).map_err(|error| fs("list").into_error(error))? {
			let Some(dir) = number(dir_path.file_name()) else {
				continue;
			};
			for file_path in self.fs.read_dir(&dir_path).map_err(|error| fs("list").into_error(error))? {
				if file_path.extension().is_some_and(|extension| extension == "borg")
					&& let Some(name) = number(file_path.file_stem())
				{
					keys.push(BlockFileKey {
						dir,
						name,
					});
				}
			}
		}
		Ok(keys)
	}
}

fn number(part: Option<&OsStr>) -> Option<u64> {
	part.and_then(|part| part.to_str()).and_then(|part| part.parse().ok())
}

#[derive(Clone)]
pub enum ColumnStore {
	Store(FsColumnStore<Fs>),
	#[cfg(feature = "testing")]
	Testing(TestingColumnStore<Fs>),
}

impl ColumnStore {
	#[cfg(reifydb_target = "host")]
	pub fn host(dir: PathBuf) -> Result<Self, ValueError> {
		Ok(ColumnStore::Store(FsColumnStore::new(Fs::Host(HostFs::new()), dir)?))
	}

	pub fn memory() -> Result<Self, ValueError> {
		Ok(ColumnStore::Store(FsColumnStore::new(Fs::Memory(MemoryFs::new()), PathBuf::from("/column"))?))
	}

	pub fn write(&self, key: &BlockFileKey, data: &BlockData) -> Result<(), ValueError> {
		match self {
			ColumnStore::Store(store) => store.write(key, data),
			#[cfg(feature = "testing")]
			ColumnStore::Testing(store) => store.write(key, data),
		}
	}

	pub fn open(&self, key: &BlockFileKey) -> Result<Option<BlockHandle<File>>, ValueError> {
		match self {
			ColumnStore::Store(store) => store.open(key),
			#[cfg(feature = "testing")]
			ColumnStore::Testing(store) => store.open(key),
		}
	}

	pub fn remove(&self, key: &BlockFileKey) -> Result<(), ValueError> {
		match self {
			ColumnStore::Store(store) => store.remove(key),
			#[cfg(feature = "testing")]
			ColumnStore::Testing(store) => store.remove(key),
		}
	}

	pub fn list(&self) -> Result<Vec<BlockFileKey>, ValueError> {
		match self {
			ColumnStore::Store(store) => store.list(),
			#[cfg(feature = "testing")]
			ColumnStore::Testing(store) => store.list(),
		}
	}

	pub fn session(&self) -> &VortexSession {
		match self {
			ColumnStore::Store(store) => store.session(),
			#[cfg(feature = "testing")]
			ColumnStore::Testing(store) => store.session(),
		}
	}
}

#[cfg(test)]
mod tests;

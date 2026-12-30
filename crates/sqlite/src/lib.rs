// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

#[cfg(not(target_os = "linux"))]
use std::env;
#[cfg(not(target_arch = "wasm32"))]
use std::process;
use std::{
	fs::{remove_dir_all, remove_file},
	path::{Path, PathBuf},
};

use reifydb_value::byte_size::ByteSize;
use uuid::Uuid;

pub mod batch;
#[cfg(not(target_arch = "wasm32"))]
pub mod connection;
#[cfg(not(target_arch = "wasm32"))]
pub mod error;
#[cfg(not(target_arch = "wasm32"))]
pub mod memory;
#[cfg(not(target_arch = "wasm32"))]
pub mod pool;
#[cfg(not(target_arch = "wasm32"))]
pub mod pragma;
#[cfg(not(target_arch = "wasm32"))]
pub mod wal;

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DbPath {
	File(PathBuf),

	Tmpfs(PathBuf),

	Memory(PathBuf),
}

#[derive(Debug)]
pub struct SqliteTempPathGuard {
	base_path: Option<PathBuf>,
}

impl SqliteTempPathGuard {
	pub fn new(path: &DbPath) -> Self {
		let base_path = match path {
			DbPath::Memory(p) | DbPath::Tmpfs(p) => Some(p.clone()),
			DbPath::File(_) => None,
		};
		Self {
			base_path,
		}
	}

	pub fn disarm(&mut self) {
		self.base_path = None;
	}
}

impl Drop for SqliteTempPathGuard {
	fn drop(&mut self) {
		let Some(base) = self.base_path.take() else {
			return;
		};
		let _ = remove_file(&base);
		for suffix in ["-shm", "-wal", "-journal"] {
			let mut companion = base.clone().into_os_string();
			companion.push(suffix);
			let _ = remove_file(PathBuf::from(companion));
		}
		let derived_dir = base.with_extension("");
		if derived_dir != base {
			let _ = remove_dir_all(&derived_dir);
		}
	}
}

#[cfg(not(target_arch = "wasm32"))]
fn memory_file_name() -> String {
	format!("reifydb_{}_{}.db", process::id(), Uuid::new_v4())
}

#[cfg(target_arch = "wasm32")]
fn memory_file_name() -> String {
	format!("reifydb_{}.db", Uuid::new_v4())
}

fn memory_dir() -> PathBuf {
	#[cfg(target_os = "linux")]
	{
		PathBuf::from("/dev/shm")
	}
	#[cfg(not(target_os = "linux"))]
	{
		env::temp_dir()
	}
}

#[derive(Debug, Clone)]
pub struct SqliteConfig {
	pub path: DbPath,
	pub flags: OpenFlags,
	pub synchronous_mode: Option<SynchronousMode>,
	pub temp_store: Option<TempStore>,
	pub cache_size: Option<ByteSize>,
	pub wal_autocheckpoint: Option<u32>,
	pub page_size: Option<ByteSize>,
	pub mmap_size: Option<ByteSize>,
	pub prepared_statement_cache_capacity: u32,
	pub read_pool_size: u32,
}

impl SqliteConfig {
	pub fn new<P: AsRef<Path>>(path: P) -> Self {
		Self {
			path: DbPath::File(path.as_ref().to_path_buf()),
			flags: OpenFlags::default(),
			synchronous_mode: Some(SynchronousMode::Normal),
			temp_store: Some(TempStore::Memory),
			cache_size: Some(ByteSize::from_kib(2000)),
			wal_autocheckpoint: Some(1000),
			page_size: Some(ByteSize::from_bytes(4096)),
			mmap_size: Some(ByteSize::from_mib(64)),
			prepared_statement_cache_capacity: 1024,
			read_pool_size: 4,
		}
	}

	pub fn safe<P: AsRef<Path>>(path: P) -> Self {
		Self {
			path: DbPath::File(path.as_ref().to_path_buf()),
			flags: OpenFlags::default(),
			synchronous_mode: Some(SynchronousMode::Full),
			temp_store: Some(TempStore::File),
			cache_size: Some(ByteSize::from_kib(2000)),
			wal_autocheckpoint: Some(1000),
			page_size: Some(ByteSize::from_bytes(4096)),
			mmap_size: Some(ByteSize::ZERO),
			prepared_statement_cache_capacity: 128,
			read_pool_size: 4,
		}
	}
	pub fn tmpfs() -> Self {
		Self {
			path: DbPath::Tmpfs(PathBuf::from(format!("/tmp/reifydb_{}.db", Uuid::new_v4()))),
			flags: OpenFlags::default(),
			synchronous_mode: Some(SynchronousMode::Off),
			temp_store: Some(TempStore::Memory),
			cache_size: Some(ByteSize::from_kib(2000)),
			wal_autocheckpoint: Some(10000),
			page_size: Some(ByteSize::from_bytes(16384)),
			mmap_size: Some(ByteSize::ZERO),
			prepared_statement_cache_capacity: 128,
			read_pool_size: 4,
		}
	}

	pub fn in_memory() -> (Self, SqliteTempPathGuard) {
		let path = DbPath::Memory(memory_dir().join(memory_file_name()));
		let guard = SqliteTempPathGuard::new(&path);
		(
			Self {
				path,
				flags: OpenFlags::default(),
				synchronous_mode: Some(SynchronousMode::Off),
				temp_store: Some(TempStore::Memory),
				cache_size: Some(ByteSize::from_kib(2000)),
				wal_autocheckpoint: Some(10000),
				page_size: Some(ByteSize::from_bytes(16384)),
				mmap_size: Some(ByteSize::ZERO),
				prepared_statement_cache_capacity: 128,
				read_pool_size: 2,
			},
			guard,
		)
	}

	pub fn test() -> (Self, SqliteTempPathGuard) {
		let path = DbPath::Memory(memory_dir().join(memory_file_name()));
		let guard = SqliteTempPathGuard::new(&path);
		(
			Self {
				path,
				flags: OpenFlags::default(),
				synchronous_mode: Some(SynchronousMode::Off),
				temp_store: Some(TempStore::Memory),
				cache_size: Some(ByteSize::from_kib(1000)),
				wal_autocheckpoint: Some(10000),
				page_size: Some(ByteSize::from_bytes(4096)),
				mmap_size: Some(ByteSize::ZERO),
				prepared_statement_cache_capacity: 32,
				read_pool_size: 2,
			},
			guard,
		)
	}

	pub fn path<P: AsRef<Path>>(mut self, path: P) -> Self {
		self.path = DbPath::File(path.as_ref().to_path_buf());
		self
	}

	pub fn flags(mut self, flags: OpenFlags) -> Self {
		self.flags = flags;
		self
	}

	pub fn synchronous_mode(mut self, mode: impl Into<Option<SynchronousMode>>) -> Self {
		self.synchronous_mode = mode.into();
		self
	}

	pub fn temp_store(mut self, store: impl Into<Option<TempStore>>) -> Self {
		self.temp_store = store.into();
		self
	}

	pub fn read_pool_size(mut self, size: u32) -> Self {
		self.read_pool_size = size.max(1);
		self
	}

	pub fn cache_size(mut self, size: impl Into<Option<ByteSize>>) -> Self {
		self.cache_size = size.into();
		self
	}

	pub fn wal_autocheckpoint(mut self, pages: impl Into<Option<u32>>) -> Self {
		self.wal_autocheckpoint = pages.into();
		self
	}

	pub fn page_size(mut self, size: impl Into<Option<ByteSize>>) -> Self {
		self.page_size = size.into();
		self
	}

	pub fn mmap_size(mut self, size: impl Into<Option<ByteSize>>) -> Self {
		self.mmap_size = size.into();
		self
	}
}

impl Default for SqliteConfig {
	fn default() -> Self {
		Self::new("reifydb.db")
	}
}

#[derive(Debug, Clone)]
pub struct OpenFlags {
	pub read_write: bool,
	pub create: bool,
	pub full_mutex: bool,
	pub no_mutex: bool,
	pub shared_cache: bool,
	pub private_cache: bool,
	pub uri: bool,
}

impl OpenFlags {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn read_write(mut self, enabled: bool) -> Self {
		self.read_write = enabled;
		self
	}

	pub fn create(mut self, enabled: bool) -> Self {
		self.create = enabled;
		self
	}

	pub fn full_mutex(mut self, enabled: bool) -> Self {
		self.full_mutex = enabled;
		self.no_mutex = !enabled;
		self
	}

	pub fn no_mutex(mut self, enabled: bool) -> Self {
		self.no_mutex = enabled;
		self.full_mutex = !enabled;
		self
	}

	pub fn shared_cache(mut self, enabled: bool) -> Self {
		self.shared_cache = enabled;
		self.private_cache = !enabled;
		self
	}

	pub fn private_cache(mut self, enabled: bool) -> Self {
		self.private_cache = enabled;
		self.shared_cache = !enabled;
		self
	}

	pub fn uri(mut self, enabled: bool) -> Self {
		self.uri = enabled;
		self
	}
}

impl Default for OpenFlags {
	fn default() -> Self {
		Self {
			read_write: true,
			create: true,
			full_mutex: true,
			no_mutex: false,
			shared_cache: false,
			private_cache: false,
			uri: false,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SynchronousMode {
	Off,
	Normal,
	Full,
	Extra,
}

impl SynchronousMode {
	pub fn as_str(&self) -> &'static str {
		match self {
			SynchronousMode::Off => "OFF",
			SynchronousMode::Normal => "NORMAL",
			SynchronousMode::Full => "FULL",
			SynchronousMode::Extra => "EXTRA",
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TempStore {
	Default,
	File,
	Memory,
}

impl TempStore {
	pub fn as_str(&self) -> &'static str {
		match self {
			TempStore::Default => "DEFAULT",
			TempStore::File => "FILE",
			TempStore::Memory => "MEMORY",
		}
	}
}

#[cfg(test)]
mod tests;

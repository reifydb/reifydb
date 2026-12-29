// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashSet,
	path::{Path, PathBuf},
};

use reifydb_codec::log::{
	LogIndex, LogOffset, LogVersion,
	index::{ENTRY_BYTES, Entry, HEADER_BYTES, Header, MAGIC, TimestampRange, decode_entry, encode_entry},
	record::Record,
};
use reifydb_runtime::io::fs::{
	Create, Filesystem, FsError, Len, Open, OpenMut, Pread, Rename, SyncData, SyncDir, Truncate, Unlink,
};
use reifydb_value::byte_size::ByteSize;

use crate::{
	error::StoreLogError,
	partition::index_base_of,
	segment::{Scan, Stop, discard, read_exact, scan_from, scan_upto, staging, write_all},
};

const FIND_BATCH: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Recovery {
	pub read: usize,
	pub kept: usize,
	pub truncated: bool,
}

pub struct Index<F: Filesystem> {
	path: PathBuf,
	file: F::FileMut,
	header: Header,
	interval: ByteSize,
	entries: Vec<Entry>,
}

impl<F: Filesystem> Index<F> {
	pub fn create(
		fs: &F,
		path: &Path,
		base_version: LogVersion,
		base_index: LogIndex,
		interval: ByteSize,
	) -> Result<Self, StoreLogError>
	where
		F: Create + Open + Rename + SyncDir + Unlink,
	{
		match fs.open(path) {
			Ok(_) => return Err(StoreLogError::AlreadyExists(path.to_path_buf())),
			Err(FsError::NotFound(_)) => {}
			Err(error) => return Err(error.into()),
		}
		let header = Header::new(base_version, base_index);
		let staging = staging(path);
		discard(fs, &staging)?;
		let file = fs.create(&staging, HEADER_BYTES as u64)?;
		write_all(&file, &staging, 0, &header.encode())?;
		file.sync_data()?;
		fs.rename(&staging, path)?;
		fs.sync_dir(parent(path))?;
		Ok(Self {
			path: path.to_path_buf(),
			file,
			header,
			interval,
			entries: Vec::new(),
		})
	}

	pub fn create_unsynced(
		fs: &F,
		path: &Path,
		base_version: LogVersion,
		base_index: LogIndex,
		interval: ByteSize,
	) -> Result<Self, StoreLogError>
	where
		F: Create + Open + Unlink,
	{
		match fs.open(path) {
			Ok(_) => return Err(StoreLogError::AlreadyExists(path.to_path_buf())),
			Err(FsError::NotFound(_)) => {}
			Err(error) => return Err(error.into()),
		}
		let header = Header::new(base_version, base_index);
		let file = fs.create(path, HEADER_BYTES as u64)?;
		write_all(&file, path, 0, &header.encode())?;
		Ok(Self {
			path: path.to_path_buf(),
			file,
			header,
			interval,
			entries: Vec::new(),
		})
	}

	pub fn recover(fs: &F, path: &Path, interval: ByteSize, log: &Scan) -> Result<(Self, Recovery), StoreLogError>
	where
		F: OpenMut,
	{
		let file = fs.open_mut(path)?;
		let len = file.len()?;
		let (header, mut entries) = load(&file, path, len)?;
		let truncated = !(len - HEADER_BYTES as u64).is_multiple_of(ENTRY_BYTES as u64);
		let read = entries.len();
		let anchors = anchors(log);
		entries.retain(|entry| anchors.contains(&(entry.version, entry.index, entry.offset)));
		let recovery = Recovery {
			read,
			kept: entries.len(),
			truncated,
		};
		let index = Self {
			path: path.to_path_buf(),
			file,
			header,
			interval,
			entries,
		};
		index.file.truncate(index.end())?;
		index.file.sync_data()?;
		Ok((index, recovery))
	}

	pub fn append(
		&mut self,
		version: LogVersion,
		index: LogIndex,
		offset: LogOffset,
	) -> Result<bool, StoreLogError> {
		if !self.due(offset) {
			return Ok(false);
		}
		let entry = Entry {
			version,
			index,
			offset,
		};
		let at = self.end();
		write_all(&self.file, &self.path, at, &encode_entry(&self.header, entry))?;
		self.entries.push(entry);
		Ok(true)
	}

	pub fn truncate_to(&mut self, index: LogIndex) -> Result<(), StoreLogError> {
		self.entries.retain(|entry| entry.index < index);
		self.file.truncate(self.end())?;
		Ok(self.file.sync_data()?)
	}

	pub fn rebase(&mut self, base_index: LogIndex) -> Result<(), StoreLogError> {
		self.header.base_index = base_index;
		self.header.timestamps = None;
		write_all(&self.file, &self.path, 0, &self.header.encode())?;
		Ok(self.file.sync_data()?)
	}

	pub fn seal(&mut self, timestamps: Option<TimestampRange>) -> Result<(), StoreLogError> {
		self.header.timestamps = timestamps;
		write_all(&self.file, &self.path, 0, &self.header.encode())?;
		Ok(self.file.sync_data()?)
	}

	pub fn sync(&self) -> Result<(), StoreLogError> {
		Ok(self.file.sync_data()?)
	}

	pub fn lookup(&self, version: LogVersion) -> LogOffset {
		offset_of(&self.entries, version)
	}

	pub fn entries(&self) -> &[Entry] {
		&self.entries
	}

	pub fn header(&self) -> Header {
		self.header
	}

	pub fn path(&self) -> &Path {
		&self.path
	}

	fn due(&self, offset: LogOffset) -> bool {
		match self.entries.last() {
			None => true,
			Some(last) => offset.distance_from(last.offset) >= self.interval.as_bytes(),
		}
	}

	fn end(&self) -> u64 {
		HEADER_BYTES as u64 + (self.entries.len() * ENTRY_BYTES) as u64
	}
}

pub fn finish<F: Filesystem + OpenMut>(
	fs: &F,
	path: &Path,
	timestamps: Option<TimestampRange>,
) -> Result<(), StoreLogError> {
	let file = fs.open_mut(path)?;
	let mut header = head(&file, path, file.len()?)?;
	header.timestamps = timestamps;
	write_all(&file, path, 0, &header.encode())?;
	Ok(file.sync_data()?)
}

pub fn read<F: Open>(fs: &F, path: &Path) -> Result<(Header, Vec<Entry>), StoreLogError> {
	let file = fs.open(path)?;
	let len = file.len()?;
	load(&file, path, len)
}

pub fn header<F: Open>(fs: &F, path: &Path) -> Result<Header, StoreLogError> {
	let file = fs.open(path)?;
	let len = file.len()?;
	head(&file, path, len)
}

pub fn find<F: Open>(
	fs: &F,
	path: &Path,
	entries: &[Entry],
	version: LogVersion,
) -> Result<Option<Record>, StoreLogError> {
	let scan = scan_from(fs, path, offset_of(entries, version))?;
	Ok(scan.records.into_iter().find(|record| record.version == version))
}

pub fn offset_of(entries: &[Entry], version: LogVersion) -> LogOffset {
	at_or_before(entries.partition_point(|entry| entry.version <= version), entries)
}

pub fn find_at<F: Open>(
	fs: &F,
	path: &Path,
	entries: &[Entry],
	index: LogIndex,
	end: Option<LogOffset>,
) -> Result<Option<Record>, StoreLogError> {
	let mut at = offset_of_index(entries, index);
	let mut last = None;
	loop {
		let scan = scan_upto(fs, path, at, last, FIND_BATCH, None, end)?;
		for record in scan.records {
			if record.index == index {
				return Ok(Some(record));
			}
			at = at.advance(record.encoded_len() as u64);
			last = Some(record.version);
		}
		if scan.stop != Stop::Limit {
			return Ok(None);
		}
	}
}

pub fn offset_of_index(entries: &[Entry], index: LogIndex) -> LogOffset {
	at_or_before(entries.partition_point(|entry| entry.index <= index), entries)
}

fn at_or_before(at: usize, entries: &[Entry]) -> LogOffset {
	if at == 0 {
		LogOffset::ZERO
	} else {
		entries[at - 1].offset
	}
}

fn head<H: Pread>(file: &H, path: &Path, len: u64) -> Result<Header, StoreLogError> {
	if len < HEADER_BYTES as u64 {
		return Err(StoreLogError::IndexShort {
			path: path.to_path_buf(),
			len,
		});
	}
	let mut raw = [0u8; HEADER_BYTES];
	if !read_exact(file, 0, &mut raw)? {
		return Err(StoreLogError::IndexShort {
			path: path.to_path_buf(),
			len,
		});
	}
	let found = u32::from_le_bytes(raw[0..4].try_into().unwrap());
	if found != MAGIC {
		return Err(StoreLogError::IndexMagic {
			path: path.to_path_buf(),
			found,
		});
	}
	let header = Header::decode(&raw).ok_or_else(|| StoreLogError::IndexCorrupt(path.to_path_buf()))?;
	let named = path.file_name().and_then(|name| name.to_str()).and_then(index_base_of);
	if named.is_some_and(|named| named != header.base_version) {
		return Err(StoreLogError::IndexCorrupt(path.to_path_buf()));
	}
	Ok(header)
}

fn load<H: Pread>(file: &H, path: &Path, len: u64) -> Result<(Header, Vec<Entry>), StoreLogError> {
	let header = head(file, path, len)?;
	let count = ((len - HEADER_BYTES as u64) / ENTRY_BYTES as u64) as usize;
	let mut entries = Vec::with_capacity(count);
	for slot in 0..count {
		let mut raw = [0u8; ENTRY_BYTES];
		let at = HEADER_BYTES as u64 + (slot * ENTRY_BYTES) as u64;
		if !read_exact(file, at, &mut raw)? {
			break;
		}
		if let Some(entry) = decode_entry(&header, &raw) {
			entries.push(entry);
		}
	}
	Ok((header, entries))
}

fn anchors(log: &Scan) -> HashSet<(LogVersion, LogIndex, LogOffset)> {
	let mut out = HashSet::with_capacity(log.records.len());
	let mut at = LogOffset::ZERO;
	for record in &log.records {
		out.insert((record.version, record.index, at));
		at = at.advance(record.encoded_len() as u64);
	}
	out
}

fn parent(path: &Path) -> &Path {
	match path.parent() {
		Some(parent) if !parent.as_os_str().is_empty() => parent,
		_ => Path::new("."),
	}
}

#[cfg(test)]
mod tests;

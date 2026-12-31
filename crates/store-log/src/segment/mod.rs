// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::{Path, PathBuf};

use reifydb_codec::log::{
	LogOffset, LogVersion,
	record::{HEADER_BYTES, Header, RESERVED, Record},
};
use reifydb_runtime::io::fs::{
	Create, Filesystem, FsError, Len, Open, OpenMut, Pread, Pwrite, Rename, Reserve, SyncData, SyncDir, Truncate,
	Unlink,
};
use reifydb_value::byte_size::ByteSize;

use crate::error::StoreLogError;

pub const STAGING_SUFFIX: &str = ".staging";
pub const SPARE_NAME: &str = "spare.log.staging";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
	Unwritten,
	Eof,
	Corrupt(LogOffset),
	Stale(LogOffset),
	Limit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scan {
	pub records: Vec<Record>,
	pub end: LogOffset,
	pub stop: Stop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Torn {
	pub base: LogVersion,
	pub from: LogOffset,
}

pub struct Segment<F: Filesystem> {
	path: PathBuf,
	file: F::FileMut,
	capacity: ByteSize,
	head: LogOffset,
	torn: bool,
	regrow: Option<ByteSize>,
}

impl<F: Filesystem> Segment<F> {
	pub fn create(fs: &F, path: &Path, capacity: ByteSize) -> Result<Self, StoreLogError>
	where
		F: Create + Open + Rename + SyncDir + Unlink,
	{
		match fs.open(path) {
			Ok(_) => return Err(StoreLogError::AlreadyExists(path.to_path_buf())),
			Err(FsError::NotFound(_)) => {}
			Err(error) => return Err(error.into()),
		}
		let staging = staging(path);
		discard(fs, &staging)?;
		let file = fs.create(&staging, capacity.as_bytes())?;
		file.reserve(capacity.as_bytes())?;
		file.sync_data()?;
		fs.rename(&staging, path)?;
		fs.sync_dir(parent(path))?;
		Ok(Self {
			path: path.to_path_buf(),
			file,
			capacity,
			head: LogOffset::ZERO,
			torn: false,
			regrow: None,
		})
	}

	pub fn recover(fs: &F, path: &Path) -> Result<(Self, Scan), StoreLogError>
	where
		F: OpenMut,
	{
		let file = fs.open_mut(path)?;
		file.sync_data()?;
		let capacity = ByteSize::from_bytes(file.len()?);
		let scan = walk(&file, path, capacity, LogOffset::ZERO, None, None, false, None)?;
		let torn = matches!(scan.stop, Stop::Corrupt(_) | Stop::Stale(_));
		let segment = Self {
			path: path.to_path_buf(),
			file,
			capacity,
			head: scan.end,
			torn,
			regrow: None,
		};
		Ok((segment, scan))
	}

	pub fn append(&mut self, record: &Record) -> Result<LogOffset, StoreLogError> {
		if let Some(capacity) = self.regrow.take() {
			self.reset(capacity)?;
		}
		let bytes = record.encode();
		let needed = bytes.len() as u64;
		let remaining = self.capacity.as_bytes() - self.head.as_u64();
		if remaining < needed {
			return Err(StoreLogError::SegmentFull {
				path: self.path.clone(),
				needed,
				remaining,
			});
		}
		if self.torn {
			self.file.truncate(self.head.as_u64())?;
			self.file.truncate(self.capacity.as_bytes())?;
			self.torn = false;
		}
		let offset = self.head;
		write_all(&self.file, &self.path, offset.as_u64(), &bytes)?;
		self.head = self.head.advance(needed);
		Ok(offset)
	}

	pub fn reset(&mut self, capacity: ByteSize) -> Result<(), StoreLogError> {
		self.file.truncate(0)?;
		self.file.truncate(capacity.as_bytes())?;
		self.file.sync_data()?;
		self.head = LogOffset::ZERO;
		self.capacity = capacity;
		self.torn = false;
		self.regrow = None;
		Ok(())
	}

	pub fn regrow_on_append(&mut self, capacity: ByteSize) {
		self.regrow = Some(capacity);
	}

	pub fn truncate_to(&mut self, offset: LogOffset) -> Result<(), StoreLogError> {
		self.file.truncate(offset.as_u64())?;
		self.file.sync_data()?;
		self.head = offset;
		self.capacity = ByteSize::from_bytes(offset.as_u64());
		Ok(())
	}

	pub fn cut(&mut self) -> Result<(), StoreLogError> {
		self.capacity = ByteSize::from_bytes(self.head.as_u64());
		self.file.truncate(self.head.as_u64())?;
		Ok(())
	}

	pub fn seal(&mut self) -> Result<(), StoreLogError> {
		self.cut()?;
		Ok(self.file.sync_data()?)
	}

	pub fn path(&self) -> &Path {
		&self.path
	}

	pub fn head(&self) -> LogOffset {
		self.head
	}

	pub fn torn(&self) -> bool {
		self.torn
	}

	pub fn capacity(&self) -> ByteSize {
		self.capacity
	}
}

pub struct Spare<F: Filesystem> {
	path: PathBuf,
	file: F::FileMut,
	capacity: ByteSize,
}

impl<F: Filesystem> Spare<F> {
	pub fn create(fs: &F, dir: &Path, capacity: ByteSize) -> Result<Self, StoreLogError>
	where
		F: Create + Unlink,
	{
		let path = dir.join(SPARE_NAME);
		let file = fs.create(&path, capacity.as_bytes())?;
		file.reserve(capacity.as_bytes())?;
		file.sync_data()?;
		Ok(Self {
			path,
			file,
			capacity,
		})
	}

	pub fn adopt(self, fs: &F, path: &Path) -> Result<Segment<F>, StoreLogError>
	where
		F: Rename,
	{
		fs.rename(&self.path, path)?;
		Ok(Segment {
			path: path.to_path_buf(),
			file: self.file,
			capacity: self.capacity,
			head: LogOffset::ZERO,
			torn: false,
			regrow: None,
		})
	}
}

pub fn scan<F: Open>(fs: &F, path: &Path) -> Result<Scan, StoreLogError> {
	scan_from(fs, path, LogOffset::ZERO)
}

pub fn scan_from<F: Open>(fs: &F, path: &Path, from: LogOffset) -> Result<Scan, StoreLogError> {
	let file = fs.open(path)?;
	let capacity = ByteSize::from_bytes(file.len()?);
	walk(&file, path, capacity, from, None, None, true, None)
}

pub(crate) fn scan_tail<F: Open>(fs: &F, path: &Path) -> Result<Scan, StoreLogError> {
	let file = fs.open(path)?;
	let capacity = ByteSize::from_bytes(file.len()?);
	walk(&file, path, capacity, LogOffset::ZERO, None, None, false, None)
}

pub fn scan_upto<F: Open>(
	fs: &F,
	path: &Path,
	from: LogOffset,
	after: Option<LogVersion>,
	limit: usize,
	torn: Option<LogOffset>,
	end: Option<LogOffset>,
) -> Result<Scan, StoreLogError> {
	let file = fs.open(path)?;
	let len = file.len()?;
	let capacity = ByteSize::from_bytes(end.map_or(len, |end| len.min(end.as_u64())));
	walk(&file, path, capacity, from, after, Some(limit), true, torn)
}

fn walk<H: Pread>(
	file: &H,
	path: &Path,
	capacity: ByteSize,
	from: LogOffset,
	after: Option<LogVersion>,
	limit: Option<usize>,
	strict: bool,
	torn: Option<LogOffset>,
) -> Result<Scan, StoreLogError> {
	let mut records = Vec::new();
	let mut offset = from;
	let mut previous = after;
	let mut first_corrupt: Option<LogOffset> = None;
	loop {
		if limit.is_some_and(|max| records.len() >= max) {
			return Ok(clean(records, offset, Stop::Limit, first_corrupt));
		}
		if capacity.as_bytes().saturating_sub(offset.as_u64()) < HEADER_BYTES as u64 {
			return Ok(clean(records, offset, Stop::Eof, first_corrupt));
		}
		let mut header = [0u8; HEADER_BYTES];
		if !read_exact(file, offset.as_u64(), &mut header)? {
			return Ok(clean(records, offset, Stop::Eof, first_corrupt));
		}
		let header = Header::decode(&header);
		if header.is_end() {
			return Ok(clean(records, offset, Stop::Unwritten, first_corrupt));
		}
		let Some(payload_len) = header.payload_len() else {
			if let Some(result) = escalated(path, first_corrupt) {
				return result;
			}
			return Ok(stopped(records, offset, Stop::Corrupt(offset)));
		};
		let total = HEADER_BYTES as u64 + payload_len as u64;
		if capacity.as_bytes().saturating_sub(offset.as_u64()) < total {
			if let Some(result) = escalated(path, first_corrupt) {
				return result;
			}
			return Ok(stopped(records, offset, Stop::Corrupt(offset)));
		}
		let mut payload = vec![0u8; payload_len];
		read_exact(file, offset.as_u64() + HEADER_BYTES as u64, &mut payload)?;
		if !header.verify(&payload) {
			if !strict || torn == Some(offset) {
				return Ok(stopped(records, offset, Stop::Corrupt(offset)));
			}
			first_corrupt.get_or_insert(offset);
			offset = offset.advance(total);
			continue;
		}
		if header.reserved != RESERVED {
			return Err(StoreLogError::SegmentFormat {
				path: path.to_path_buf(),
				offset,
				reserved: header.reserved,
			});
		}
		let record = header.into_record(payload);
		if previous.is_some_and(|earlier| record.version <= earlier) {
			if let Some(result) = escalated(path, first_corrupt) {
				return result;
			}
			return Ok(stopped(records, offset, Stop::Stale(offset)));
		}
		if let Some(result) = escalated(path, first_corrupt) {
			return result;
		}
		previous = Some(record.version);
		records.push(record);
		offset = offset.advance(total);
	}
}

fn stopped(records: Vec<Record>, end: LogOffset, stop: Stop) -> Scan {
	Scan {
		records,
		end,
		stop,
	}
}

fn clean(records: Vec<Record>, offset: LogOffset, stop: Stop, first_corrupt: Option<LogOffset>) -> Scan {
	match first_corrupt {
		Some(first) => stopped(records, first, Stop::Corrupt(first)),
		None => stopped(records, offset, stop),
	}
}

fn escalated(path: &Path, first_corrupt: Option<LogOffset>) -> Option<Result<Scan, StoreLogError>> {
	first_corrupt.map(|first| {
		Err(StoreLogError::SegmentCorrupt {
			path: path.to_path_buf(),
			offset: first,
		})
	})
}

pub(crate) fn read_exact<H: Pread>(file: &H, mut offset: u64, buf: &mut [u8]) -> Result<bool, StoreLogError> {
	let mut read = 0;
	while read < buf.len() {
		let n = file.pread(offset, &mut buf[read..])?;
		if n == 0 {
			return Ok(false);
		}
		read += n;
		offset += n as u64;
	}
	Ok(true)
}

pub(crate) fn write_all<H: Pwrite>(file: &H, path: &Path, mut offset: u64, buf: &[u8]) -> Result<(), StoreLogError> {
	let mut written = 0;
	while written < buf.len() {
		let n = file.pwrite(offset, &buf[written..])?;
		if n == 0 {
			return Err(StoreLogError::Io {
				path: path.to_path_buf(),
				message: format!("write made no progress at offset {offset}"),
			});
		}
		written += n;
		offset += n as u64;
	}
	Ok(())
}

pub fn sync_path<F: Filesystem + OpenMut>(fs: &F, path: &Path) -> Result<(), StoreLogError> {
	Ok(fs.open_mut(path)?.sync_data()?)
}

pub fn staging(path: &Path) -> PathBuf {
	let mut name = path.as_os_str().to_os_string();
	name.push(STAGING_SUFFIX);
	PathBuf::from(name)
}

pub fn discard<F: Unlink>(fs: &F, path: &Path) -> Result<(), StoreLogError> {
	match fs.unlink(path) {
		Err(FsError::NotFound(_)) => Ok(()),
		other => Ok(other?),
	}
}

pub(crate) fn parent(path: &Path) -> &Path {
	match path.parent() {
		Some(parent) if !parent.as_os_str().is_empty() => parent,
		_ => Path::new("."),
	}
}

#[cfg(test)]
mod tests;

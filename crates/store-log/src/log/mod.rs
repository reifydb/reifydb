// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::{Path, PathBuf};

use reifydb_codec::log::{
	LogIndex, LogOffset, LogVersion, Term,
	meta::{FORMAT_VERSION, MAGIC, META_BYTES, Meta},
	record::Record,
};
use reifydb_runtime::io::fs::{
	Create, Filesystem, FsError, Len, Mkdir, Open, OpenMut, Pread, ReadDir, Rename, SyncData, SyncDir, Unlink,
};
use reifydb_value::{byte_size::ByteSize, clock::ClockNow};

use crate::{
	cursor::Cursor,
	error::StoreLogError,
	partition::{
		Config, Partition, bases_in,
		files::{delete_bases, last_of},
		log_name, sync,
	},
	reader::{log_floor, readers, record, register, unregister, version_of},
	segment::{Scan, discard, parent, scan_tail, staging, sync_path, write_all},
	writer::Writer,
};

pub const META_NAME: &str = "meta";

pub fn check_positions<F: Filesystem + Open + ReadDir>(fs: &F, dir: &Path) -> Result<(), StoreLogError> {
	let meta = load(fs, &dir.join(META_NAME))?;
	for at in 0..meta.partitions {
		let dir = dir.join(partition_name(at));
		let bases = bases_in(fs, &dir)?;
		let Some(base) = bases.last() else {
			return Err(StoreLogError::NotFound(dir));
		};
		let newest = scan_tail(fs, &dir.join(log_name(*base)))?;
		let end = last_of(fs, &dir, &bases, newest.records.last())?.map(|(version, _, _)| version);
		for (reader, position) in readers(fs, &dir)? {
			if position > end.unwrap_or(LogVersion::ZERO) {
				return Err(StoreLogError::PositionPastEnd {
					dir,
					reader,
					position,
					end,
				});
			}
		}
	}
	Ok(())
}

pub struct Log<F: Filesystem, C: ClockNow> {
	fs: F,
	dir: PathBuf,
	meta: Meta,
	writers: Vec<Writer<F, C>>,
}

impl<F, C> Log<F, C>
where
	F: Filesystem
		+ Create
		+ Mkdir
		+ Open
		+ OpenMut
		+ ReadDir
		+ Rename
		+ SyncDir
		+ Unlink
		+ Clone
		+ Send
		+ Sync
		+ 'static,
	C: ClockNow + Clone + Send + 'static,
	Partition<F, C>: Send,
{
	pub fn create_detached(
		fs: F,
		clock: C,
		dir: &Path,
		config: Config,
		partitions: u32,
	) -> Result<Self, StoreLogError> {
		if partitions == 0 {
			return Err(StoreLogError::MetaCorrupt(dir.join(META_NAME)));
		}
		fs.mkdir(dir)?;
		fs.sync_dir(parent(dir))?;
		let meta = Meta {
			version: FORMAT_VERSION,
			partitions,
			segment_bytes: config.segment_bytes,
			index_interval: config.index_interval,
			segment_age: config.segment_age,
		};
		let writers = (0..partitions)
			.map(|at| {
				let partition = Partition::create(
					fs.clone(),
					clock.clone(),
					&dir.join(partition_name(at)),
					config,
					LogVersion::ZERO,
					LogIndex::ZERO,
				)?;
				Ok(Writer::detached(fs.clone(), partition))
			})
			.collect::<Result<Vec<_>, StoreLogError>>()?;
		publish(&fs, &dir.join(META_NAME), &meta)?;
		Ok(Self {
			fs,
			dir: dir.to_path_buf(),
			meta,
			writers,
		})
	}

	pub fn open_detached(fs: F, clock: C, dir: &Path) -> Result<(Self, Vec<Scan>), StoreLogError> {
		let meta = load(&fs, &dir.join(META_NAME))?;
		let config = Config {
			segment_bytes: meta.segment_bytes,
			segment_age: meta.segment_age,
			index_interval: meta.index_interval,
		};
		let mut writers = Vec::with_capacity(meta.partitions as usize);
		let mut scans = Vec::with_capacity(meta.partitions as usize);
		for at in 0..meta.partitions {
			let (partition, scan) =
				Partition::open(fs.clone(), clock.clone(), &dir.join(partition_name(at)), config)?;
			writers.push(Writer::detached(fs.clone(), partition));
			scans.push(scan);
		}
		let log = Self {
			fs,
			dir: dir.to_path_buf(),
			meta,
			writers,
		};
		Ok((log, scans))
	}

	pub fn append(&self, partition: u32, record: &Record) -> Result<LogOffset, StoreLogError> {
		self.writer(partition)?.commit(record)
	}

	pub fn truncate_from(&self, partition: u32, index: LogIndex) -> Result<(), StoreLogError> {
		self.writer(partition)?.truncate_from(index)
	}

	pub fn drop_below(&self, partition: u32, index: LogIndex) -> Result<Vec<LogVersion>, StoreLogError> {
		let dir = self.dir_of(partition)?;
		let pinned = log_floor(&self.fs, &dir)?;
		let (staged, dropped) = self.maintain(partition, |found| {
			if index < found.commit_index() {
				return Ok((None, Vec::new()));
			}
			found.commit(index)?;
			let staged = found.compact_to(index)?;
			Ok::<_, StoreLogError>((staged, found.detach_below(index, pinned)))
		})??;
		if let Some(staged) = staged {
			sync_path(&self.fs, &staged.path)?;
			self.maintain(partition, |found| found.vote_synced(&staged))?;
		}
		delete_bases(&self.fs, &dir, &dropped)?;
		Ok(dropped)
	}

	pub fn flush(&self, partition: u32) -> Result<(), StoreLogError> {
		self.writer(partition)?.flush()
	}

	pub fn take_switched(&self, partition: u32) -> Result<bool, StoreLogError> {
		Ok(self.writer(partition)?.take_switched())
	}

	pub fn prepare(&self, partition: u32) -> Result<(), StoreLogError> {
		self.writer(partition)?.prepare()
	}

	pub fn rebase(&self, partition: u32, index: LogIndex, term: Term) -> Result<(), StoreLogError> {
		self.writer(partition)?.rebase(index, term)
	}

	pub fn durable(&self, partition: u32) -> Result<Option<LogVersion>, StoreLogError> {
		Ok(self.writer(partition)?.durable())
	}

	pub fn sync(&self) -> Result<(), StoreLogError> {
		for writer in &self.writers {
			let (dir, base) = writer.read(|partition| (partition.dir().to_path_buf(), partition.base()));
			sync(&self.fs, &dir, base)?;
		}
		Ok(())
	}

	pub fn register(&self, partition: u32, id: &str) -> Result<(), StoreLogError> {
		register(&self.fs, &self.dir_of(partition)?, id)
	}

	pub fn unregister(&self, partition: u32, id: &str) -> Result<(), StoreLogError> {
		unregister(&self.fs, &self.dir_of(partition)?, id)
	}

	pub fn record(&self, partition: u32, id: &str, version: LogVersion) -> Result<(), StoreLogError> {
		record(&self.fs, &self.dir_of(partition)?, id, version)
	}

	pub fn cursor(&self, partition: u32, id: &str) -> Result<Cursor<'_, F>, StoreLogError> {
		let dir = self.dir_of(partition)?;
		let after = version_of(&self.fs, &dir, id)?;
		let (torn, end) = self
			.writer(partition)?
			.read(|partition| (partition.torn(), (partition.base(), partition.segment().head())));
		Cursor::open_bounded(&self.fs, &dir, (after != LogVersion::ZERO).then_some(after), torn, Some(end))
	}

	pub fn read_from(&self, partition: u32, version: LogVersion) -> Result<Cursor<'_, F>, StoreLogError> {
		let dir = self.dir_of(partition)?;
		let after = LogVersion::new(version.as_u64().saturating_sub(1));
		let (torn, end) = self
			.writer(partition)?
			.read(|partition| (partition.torn(), (partition.base(), partition.segment().head())));
		Cursor::open_bounded(&self.fs, &dir, Some(after), torn, Some(end))
	}

	pub fn readers(&self, partition: u32) -> Result<Vec<(String, LogVersion)>, StoreLogError> {
		readers(&self.fs, &self.dir_of(partition)?)
	}

	pub fn head(&self) -> Option<LogVersion> {
		self.writers.iter().filter_map(Writer::durable).max()
	}

	pub fn meta(&self) -> Meta {
		self.meta
	}

	pub fn dir(&self) -> &Path {
		&self.dir
	}

	pub fn dir_of(&self, partition: u32) -> Result<PathBuf, StoreLogError> {
		self.writer(partition)?;
		Ok(self.dir.join(partition_name(partition)))
	}

	pub fn base(&self, partition: u32) -> Result<LogVersion, StoreLogError> {
		Ok(self.writer(partition)?.read(|partition| partition.base()))
	}

	pub fn bases(&self, partition: u32) -> Result<Vec<LogVersion>, StoreLogError> {
		Ok(self.writer(partition)?.read(|partition| partition.bases().to_vec()))
	}

	pub fn commit_index(&self, partition: u32) -> Result<LogIndex, StoreLogError> {
		Ok(self.writer(partition)?.read(|partition| partition.commit_index()))
	}

	pub fn segment_bytes(&self, partition: u32) -> Result<ByteSize, StoreLogError> {
		Ok(self.writer(partition)?.read(|partition| partition.config().segment_bytes))
	}

	pub fn bytes(&self, partition: u32) -> Result<ByteSize, StoreLogError> {
		let dir = self.dir_of(partition)?;
		let (head, old) = self.read(partition, |found| {
			let bases = found.bases();
			(found.segment().head(), bases[..bases.len() - 1].to_vec())
		})?;
		let mut total = ByteSize::from_bytes(head.as_u64());
		for base in old {
			let len = match self.fs.open(&dir.join(log_name(base))) {
				Ok(file) => file.len()?,
				Err(FsError::NotFound(_)) => continue,
				Err(error) => return Err(error.into()),
			};
			total = total.saturating_add(ByteSize::from_bytes(len));
		}
		Ok(total)
	}

	pub fn read<R>(&self, partition: u32, act: impl FnOnce(&Partition<F, C>) -> R) -> Result<R, StoreLogError> {
		Ok(self.writer(partition)?.read(act))
	}

	pub fn maintain<R>(
		&self,
		partition: u32,
		act: impl FnOnce(&mut Partition<F, C>) -> R,
	) -> Result<R, StoreLogError> {
		Ok(self.writer(partition)?.maintain(act))
	}

	fn writer(&self, partition: u32) -> Result<&Writer<F, C>, StoreLogError> {
		self.writers.get(partition as usize).ok_or_else(|| StoreLogError::NoSuchPartition {
			dir: self.dir.clone(),
			requested: partition,
			count: self.meta.partitions,
		})
	}
}

pub fn partition_name(at: u32) -> String {
	format!("p{at}")
}

fn publish<F: Filesystem + Create + Open + Rename + SyncDir + Unlink>(
	fs: &F,
	path: &Path,
	meta: &Meta,
) -> Result<(), StoreLogError>
where
	F::FileMut: SyncData,
{
	match fs.open(path) {
		Ok(_) => return Err(StoreLogError::AlreadyExists(path.to_path_buf())),
		Err(FsError::NotFound(_)) => {}
		Err(error) => return Err(error.into()),
	}
	let staging = staging(path);
	discard(fs, &staging)?;
	let file = fs.create(&staging, META_BYTES as u64)?;
	write_all(&file, &staging, 0, &meta.encode())?;
	file.sync_data()?;
	fs.rename(&staging, path)?;
	fs.sync_dir(path.parent().expect("a meta file always sits inside a log directory"))?;
	Ok(())
}

fn load<F: Filesystem + Open>(fs: &F, path: &Path) -> Result<Meta, StoreLogError> {
	let file = fs.open(path)?;
	let len = file.len()?;
	if len < META_BYTES as u64 {
		return Err(StoreLogError::MetaShort {
			path: path.to_path_buf(),
			len,
		});
	}
	let mut buf = [0u8; META_BYTES];
	let read = file.pread(0, &mut buf)?;
	if read < META_BYTES {
		return Err(StoreLogError::MetaShort {
			path: path.to_path_buf(),
			len: read as u64,
		});
	}
	let found = u32::from_le_bytes(buf[0..4].try_into().unwrap());
	if found != MAGIC {
		return Err(StoreLogError::MetaMagic {
			path: path.to_path_buf(),
			found,
		});
	}
	let meta = Meta::decode(&buf).ok_or_else(|| StoreLogError::MetaCorrupt(path.to_path_buf()))?;
	if meta.version != FORMAT_VERSION {
		return Err(StoreLogError::MetaVersion {
			path: path.to_path_buf(),
			found: meta.version,
			expected: FORMAT_VERSION,
		});
	}
	if meta.partitions == 0 {
		return Err(StoreLogError::MetaCorrupt(path.to_path_buf()));
	}
	Ok(meta)
}

#[cfg(test)]
mod tests;

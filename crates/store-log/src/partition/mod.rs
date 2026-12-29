// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::{Path, PathBuf};

use reifydb_codec::log::{
	LogIndex, LogOffset, LogVersion, Term,
	index::{INTERVAL_DEFAULT, TimestampRange},
	record::Record,
	vote::State,
};
use reifydb_runtime::io::fs::{Create, Filesystem, Len, Mkdir, Open, OpenMut, ReadDir, Rename, SyncDir, Unlink};
use reifydb_value::{
	byte_size::ByteSize,
	clock::ClockNow,
	value::{datetime::DateTime, duration::Duration},
};

use crate::{
	cursor::Cursor,
	error::StoreLogError,
	index::{Index, find_at, read},
	partition::files::{
		after, base_indexes_of, discard, expired, last_of, new_pair, rebuild, rebuildable, remove, sweep, widen,
	},
	reader::{clamp, log_floor, record, register, unregister, version_of},
	segment::{Scan, Segment, Torn, parent, scan, sync_path},
	vote::Vote,
};

pub(crate) mod files;
mod roll;

pub const NAME_DIGITS: usize = 20;
pub const LOG_SUFFIX: &str = ".log";
pub const INDEX_SUFFIX: &str = ".index";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
	pub segment_bytes: ByteSize,
	pub segment_age: Duration,
	pub index_interval: ByteSize,
}

impl Default for Config {
	fn default() -> Self {
		Self {
			segment_bytes: ByteSize::from_mib(256),
			segment_age: Duration::from_seconds_const(60),
			index_interval: INTERVAL_DEFAULT,
		}
	}
}

pub struct Partition<F: Filesystem, C: ClockNow> {
	fs: F,
	clock: C,
	dir: PathBuf,
	config: Config,
	bases: Vec<LogVersion>,
	base_indexes: Vec<LogIndex>,
	segment: Segment<F>,
	index: Index<F>,
	vote: Vote<F>,
	timestamps: Option<TimestampRange>,
	head: Option<LogVersion>,
	last: Option<(LogIndex, Term)>,
	opened_at: DateTime,
}

impl<F: Filesystem + Create + Mkdir + Open + OpenMut + ReadDir + Rename + SyncDir + Unlink, C: ClockNow>
	Partition<F, C>
{
	pub fn create(
		fs: F,
		clock: C,
		dir: &Path,
		config: Config,
		base: LogVersion,
		base_index: LogIndex,
	) -> Result<Self, StoreLogError> {
		fs.mkdir(dir)?;
		fs.sync_dir(parent(dir))?;
		let opened_at = clock.now();
		let vote = Vote::create(&fs, dir)?;
		let (segment, index) = new_pair(&fs, dir, config, base, base_index)?;
		Ok(Self {
			fs,
			clock,
			dir: dir.to_path_buf(),
			config,
			bases: vec![base],
			base_indexes: vec![base_index],
			segment,
			index,
			vote,
			timestamps: None,
			head: None,
			last: None,
			opened_at,
		})
	}

	pub fn open(fs: F, clock: C, dir: &Path, config: Config) -> Result<(Self, Scan), StoreLogError> {
		sweep(&fs, dir)?;
		let mut bases = bases_in(&fs, dir)?;
		let opened_at = clock.now();
		loop {
			let Some(base) = bases.last().copied() else {
				return Err(StoreLogError::NotFound(dir.to_path_buf()));
			};
			let (mut segment, scan) = Segment::recover(&fs, &dir.join(log_name(base)))?;
			if scan.records.is_empty() && segment.capacity() < config.segment_bytes {
				segment.regrow_on_append(config.segment_bytes);
			}
			let index = match Index::recover(&fs, &dir.join(index_name(base)), config.index_interval, &scan)
			{
				Ok((index, _)) => index,
				Err(error) if !rebuildable(&error) => return Err(error),
				Err(_) if scan.records.is_empty() => {
					drop(segment);
					discard(&fs, dir, base)?;
					bases.pop();
					continue;
				}
				Err(_) => rebuild(&fs, dir, config, base, &scan)?,
			};
			let timestamps = scan.records.iter().fold(None, |range, record| widen(range, record.timestamp));
			let tail = last_of(&fs, dir, &bases, scan.records.last())?;
			let head = tail.map(|(version, _, _)| version);
			let last = tail.map(|(_, index, term)| (index, term));
			let vote = Vote::open(&fs, dir)?;
			let base_indexes = base_indexes_of(&fs, dir, &bases, index.header().base_index)?;
			let mut partition = Self {
				fs,
				clock,
				dir: dir.to_path_buf(),
				config,
				bases,
				base_indexes,
				segment,
				index,
				vote,
				timestamps,
				head,
				last,
				opened_at,
			};
			if partition.behind_snapshot()? {
				let scan = partition.empty_to(after(partition.vote.state().snapshot_index))?;
				return Ok((partition, scan));
			}
			return Ok((partition, scan));
		}
	}

	pub fn append(&mut self, record: &Record) -> Result<LogOffset, StoreLogError> {
		if let Some((index, _)) = self.tail()
			&& record.index != after(index)
		{
			return Err(StoreLogError::IndexGap {
				dir: self.dir.clone(),
				expected: after(index),
				found: record.index,
			});
		}
		if let Some((_, term)) = self.tail()
			&& record.term < term
		{
			return Err(StoreLogError::TermRegression {
				dir: self.dir.clone(),
				last: term,
				found: record.term,
			});
		}
		if self.must_roll(record) {
			self.roll(record.version, record.index)?;
		}
		let offset = self.segment.append(record)?;
		self.index.append(record.version, record.index, offset)?;
		self.timestamps = widen(self.timestamps, record.timestamp);
		self.head = Some(record.version);
		self.last = Some((record.index, record.term));
		Ok(offset)
	}

	pub fn truncate_from(&mut self, index: LogIndex) -> Result<(), StoreLogError> {
		let commit = self.commit_index();
		if index <= commit {
			return Err(StoreLogError::TruncateCommitted {
				dir: self.dir.clone(),
				commit,
				found: index,
			});
		}
		if self.last_index().is_none_or(|last| index > last) {
			return Ok(());
		}
		let at = self.base_indexes.partition_point(|base| *base < index).saturating_sub(1);
		for base in self.bases[at + 1..].iter().rev() {
			remove(&self.fs, &self.dir.join(log_name(*base)))?;
			remove(&self.fs, &self.dir.join(index_name(*base)))?;
		}
		self.bases.truncate(at + 1);
		self.base_indexes.truncate(at + 1);
		let base = self.bases[at];
		let log = self.dir.join(log_name(base));
		let entries = self.dir.join(index_name(base));
		let (mut segment, scanned) = Segment::recover(&self.fs, &log)?;
		let mut cut = LogOffset::ZERO;
		for record in &scanned.records {
			if record.index >= index {
				break;
			}
			cut = cut.advance(record.encoded_len() as u64);
		}
		if cut == LogOffset::ZERO {
			segment.reset(self.config.segment_bytes)?;
			self.opened_at = self.clock.now();
		} else {
			segment.truncate_to(cut)?;
		}
		let kept = scan(&self.fs, &log)?;
		let (rebuilt, _) = Index::recover(&self.fs, &entries, self.config.index_interval, &kept)?;
		let kept = kept.records;
		self.fs.sync_dir(&self.dir)?;
		self.segment = segment;
		self.index = rebuilt;
		self.timestamps = kept.iter().fold(None, |range, record| widen(range, record.timestamp));
		self.head = kept.last().map(|record| record.version);
		self.last = kept.last().map(|record| (record.index, record.term));
		clamp(&self.fs, &self.dir, self.head.unwrap_or(LogVersion::ZERO))?;
		Ok(())
	}

	pub fn seal(&mut self) -> Result<(), StoreLogError> {
		self.index.seal(self.timestamps)?;
		self.segment.seal()
	}

	pub fn purge(&mut self, ttl: Duration) -> Result<Vec<LogVersion>, StoreLogError> {
		let Some(deadline) = self.clock.now().checked_sub(ttl) else {
			return Ok(Vec::new());
		};
		let snapshot = self.vote.state().snapshot_index;
		self.drop_bases(snapshot, Some(deadline))
	}

	pub fn drop_below(&mut self, index: LogIndex) -> Result<Vec<LogVersion>, StoreLogError> {
		self.drop_bases(index, None)
	}

	pub fn bytes(&self) -> Result<ByteSize, StoreLogError> {
		let mut total = ByteSize::from_bytes(self.segment.head().as_u64());
		for base in &self.bases[..self.bases.len() - 1] {
			let len = self.fs.open(&self.dir.join(log_name(*base)))?.len()?;
			total = total.saturating_add(ByteSize::from_bytes(len));
		}
		Ok(total)
	}

	fn drop_bases(
		&mut self,
		ceiling: LogIndex,
		deadline: Option<DateTime>,
	) -> Result<Vec<LogVersion>, StoreLogError> {
		if self.bases.len() <= 1 {
			return Ok(Vec::new());
		}
		let pinned = log_floor(&self.fs, &self.dir)?;
		let mut dropped = Vec::new();
		while self.bases.len() > 1 {
			let base = self.bases[0];
			if self.base_indexes[1] > after(ceiling) {
				break;
			}
			if let Some(deadline) = deadline
				&& !expired(&self.fs, &self.dir, base, deadline)?
			{
				break;
			}
			if pinned.is_some_and(|low| self.bases[1] > low) {
				break;
			}
			remove(&self.fs, &self.dir.join(log_name(base)))?;
			remove(&self.fs, &self.dir.join(index_name(base)))?;
			self.bases.remove(0);
			self.base_indexes.remove(0);
			dropped.push(base);
		}
		if !dropped.is_empty() {
			self.fs.sync_dir(&self.dir)?;
		}
		Ok(dropped)
	}

	pub fn register(&self, id: &str) -> Result<(), StoreLogError> {
		register(&self.fs, &self.dir, id)
	}

	pub fn unregister(&self, id: &str) -> Result<(), StoreLogError> {
		unregister(&self.fs, &self.dir, id)
	}

	pub fn record(&self, id: &str, version: LogVersion) -> Result<(), StoreLogError> {
		record(&self.fs, &self.dir, id, version)
	}

	pub fn cursor(&self, id: &str) -> Result<Cursor<'_, F>, StoreLogError> {
		let after = version_of(&self.fs, &self.dir, id)?;
		Cursor::open(&self.fs, &self.dir, (after != LogVersion::ZERO).then_some(after), self.torn())
	}

	pub fn record_at(&self, index: LogIndex) -> Result<Option<Record>, StoreLogError> {
		let at = self.base_indexes.partition_point(|base| *base <= index);
		if at == 0 {
			return Ok(None);
		}
		let base = self.bases[at - 1];
		let log = self.dir.join(log_name(base));
		if base == self.base() {
			return find_at(&self.fs, &log, self.index.entries(), index, Some(self.segment.head()));
		}
		let (_, entries) = read(&self.fs, &self.dir.join(index_name(base)))?;
		find_at(&self.fs, &log, &entries, index, None)
	}

	pub fn base_indexes(&self) -> &[LogIndex] {
		&self.base_indexes
	}

	pub fn route(&self, version: LogVersion) -> PathBuf {
		let at = self.bases.partition_point(|base| *base <= version);
		self.dir.join(log_name(self.bases[at.saturating_sub(1)]))
	}

	pub fn dir(&self) -> &Path {
		&self.dir
	}

	pub fn base(&self) -> LogVersion {
		*self.bases.last().expect("a partition always has an active segment")
	}

	pub fn bases(&self) -> &[LogVersion] {
		&self.bases
	}

	pub fn config(&self) -> Config {
		self.config
	}

	pub fn segment(&self) -> &Segment<F> {
		&self.segment
	}

	pub fn torn(&self) -> Option<Torn> {
		self.segment.torn().then(|| Torn {
			base: self.base(),
			from: self.segment.head(),
		})
	}

	pub fn index(&self) -> &Index<F> {
		&self.index
	}

	pub fn vote(&self) -> &Vote<F> {
		&self.vote
	}

	pub fn save_vote(&mut self, state: State) -> Result<(), StoreLogError> {
		self.vote.save(state)
	}

	pub fn commit(&mut self, index: LogIndex) -> Result<(), StoreLogError> {
		let low = self.commit_index();
		let high = self.last_index().unwrap_or(LogIndex::ZERO);
		if index < low || index > high {
			return Err(StoreLogError::CommitOutOfRange {
				dir: self.dir.clone(),
				low,
				high,
				found: index,
			});
		}
		self.vote.advance(index);
		Ok(())
	}

	pub fn commit_index(&self) -> LogIndex {
		self.vote.state().commit_index.min(self.last_index().unwrap_or(LogIndex::ZERO))
	}

	pub fn timestamps(&self) -> Option<TimestampRange> {
		self.timestamps
	}

	pub fn head(&self) -> Option<LogVersion> {
		self.head
	}
}

pub fn sync<F: Filesystem + OpenMut>(fs: &F, dir: &Path, base: LogVersion) -> Result<(), StoreLogError> {
	sync_path(fs, &dir.join(log_name(base)))?;
	sync_path(fs, &dir.join(index_name(base)))
}

pub fn log_name(base: LogVersion) -> String {
	format!("{:0width$}{}", base.as_u64(), LOG_SUFFIX, width = NAME_DIGITS)
}

pub fn index_name(base: LogVersion) -> String {
	format!("{:0width$}{}", base.as_u64(), INDEX_SUFFIX, width = NAME_DIGITS)
}

pub fn base_of(name: &str) -> Option<LogVersion> {
	base_from(name, LOG_SUFFIX)
}

pub(crate) fn index_base_of(name: &str) -> Option<LogVersion> {
	base_from(name, INDEX_SUFFIX)
}

fn base_from(name: &str, suffix: &str) -> Option<LogVersion> {
	let digits = name.strip_suffix(suffix)?;
	if digits.len() != NAME_DIGITS {
		return None;
	}
	digits.parse().ok().map(LogVersion::new)
}

fn name_of(path: &Path) -> Option<&str> {
	path.file_name().and_then(|name| name.to_str())
}

pub fn bases_in<F: ReadDir>(fs: &F, dir: &Path) -> Result<Vec<LogVersion>, StoreLogError> {
	let mut bases: Vec<LogVersion> = fs
		.read_dir(dir)?
		.iter()
		.filter_map(|path| path.file_name())
		.filter_map(|name| name.to_str())
		.filter_map(base_of)
		.collect();
	bases.sort_unstable();
	Ok(bases)
}

#[cfg(test)]
pub(crate) mod tests;

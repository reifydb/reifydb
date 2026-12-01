// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashSet,
	path::{Path, PathBuf},
};

use reifydb_codec::log::{
	LogIndex, LogOffset, LogVersion, Term,
	index::{DEFAULT_INTERVAL, TimestampRange},
	record::Record,
	vote::State,
};
use reifydb_runtime::io::fs::{
	Create, Filesystem, FsError, Len, Mkdir, Open, OpenMut, ReadDir, Rename, SyncDir, Unlink,
};
use reifydb_value::{
	byte_size::ByteSize,
	clock::ClockNow,
	value::{datetime::DateTime, duration::Duration},
};

#[cfg(test)]
use crate::cursor::drain as drain_cursor;
use crate::{
	cursor::Cursor,
	error::StoreLogError,
	index::{Index, find_at, header, read},
	reader::{clamp, log_floor, record, register, unregister, version_of},
	segment::{STAGING_SUFFIX, Scan, Segment, Torn, parent, scan, sync_path},
	vote::Vote,
};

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
			index_interval: DEFAULT_INTERVAL,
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
			return find_at(&self.fs, &log, self.index.entries(), index);
		}
		let (_, entries) = read(&self.fs, &self.dir.join(index_name(base)))?;
		find_at(&self.fs, &log, &entries, index)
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

	pub fn compact_to(&mut self, index: LogIndex) -> Result<(), StoreLogError> {
		let mut state = self.vote.state();
		if index == state.snapshot_index {
			return Ok(());
		}
		let low = state.snapshot_index;
		let high = self.commit_index();
		let found = if index >= low && index <= high {
			self.record_at(index)?
		} else {
			None
		};
		let Some(record) = found else {
			return Err(StoreLogError::CompactOutOfRange {
				dir: self.dir.clone(),
				low,
				high,
				found: index,
			});
		};
		state.snapshot_index = index;
		state.snapshot_term = record.term;
		self.vote.save(state)
	}

	pub fn rebase(&mut self, index: LogIndex, term: Term) -> Result<(), StoreLogError> {
		let mut state = self.vote.state();
		state.commit_index = state.commit_index.max(index);
		state.snapshot_index = index;
		state.snapshot_term = term;
		self.vote.save(state)?;
		self.empty_to(after(index))?;
		Ok(())
	}

	pub fn last_index(&self) -> Option<LogIndex> {
		self.tail().map(|(index, _)| index)
	}

	pub fn last_term(&self) -> Option<Term> {
		self.tail().map(|(_, term)| term)
	}

	fn tail(&self) -> Option<(LogIndex, Term)> {
		self.last.or_else(|| {
			let state = self.vote.state();
			(state.snapshot_index != LogIndex::ZERO).then_some((state.snapshot_index, state.snapshot_term))
		})
	}

	fn behind_snapshot(&self) -> Result<bool, StoreLogError> {
		let state = self.vote.state();
		let held = self.last.map(|(index, _)| index).unwrap_or(before(self.base_indexes[0]));
		if held < state.snapshot_index {
			return Ok(true);
		}
		Ok(state.snapshot_index != LogIndex::ZERO
			&& self.record_at(state.snapshot_index)?
				.is_some_and(|record| record.term != state.snapshot_term))
	}

	fn empty_to(&mut self, base_index: LogIndex) -> Result<Scan, StoreLogError> {
		for base in self.bases[1..].iter().rev() {
			remove(&self.fs, &self.dir.join(log_name(*base)))?;
			remove(&self.fs, &self.dir.join(index_name(*base)))?;
		}
		self.bases.truncate(1);
		self.base_indexes.truncate(1);
		let base = self.bases[0];
		let log = self.dir.join(log_name(base));
		let (mut segment, _) = Segment::recover(&self.fs, &log)?;
		segment.reset(self.config.segment_bytes)?;
		let scanned = scan(&self.fs, &log)?;
		let (mut index, _) = Index::recover(
			&self.fs,
			&self.dir.join(index_name(base)),
			self.config.index_interval,
			&scanned,
		)?;
		index.rebase(base_index)?;
		self.fs.sync_dir(&self.dir)?;
		self.segment = segment;
		self.index = index;
		self.base_indexes[0] = base_index;
		self.timestamps = None;
		self.head = None;
		self.last = None;
		self.opened_at = self.clock.now();
		clamp(&self.fs, &self.dir, LogVersion::ZERO)?;
		Ok(scanned)
	}

	fn must_roll(&self, record: &Record) -> bool {
		let head = self.segment.head();
		if head == LogOffset::ZERO {
			return false;
		}
		if head.as_u64() + record.encoded_len() as u64 > self.segment.capacity().as_bytes() {
			return true;
		}
		self.aged()
	}

	fn aged(&self) -> bool {
		match self.clock.now().checked_sub(self.config.segment_age) {
			Some(deadline) => self.opened_at <= deadline,
			None => false,
		}
	}

	fn roll(&mut self, base: LogVersion, base_index: LogIndex) -> Result<(), StoreLogError> {
		self.seal()?;
		let (segment, index) = new_pair(&self.fs, &self.dir, self.config, base, base_index)?;
		self.segment = segment;
		self.index = index;
		self.bases.push(base);
		self.base_indexes.push(base_index);
		self.timestamps = None;
		self.opened_at = self.clock.now();
		Ok(())
	}
}

fn base_indexes_of<F: Filesystem + Open>(
	fs: &F,
	dir: &Path,
	bases: &[LogVersion],
	active: LogIndex,
) -> Result<Vec<LogIndex>, StoreLogError> {
	let mut out = vec![active; bases.len()];
	for at in (0..bases.len() - 1).rev() {
		out[at] = match header(fs, &dir.join(index_name(bases[at]))) {
			Ok(found) => found.base_index,
			Err(error) if !rebuildable(&error) => return Err(error),
			Err(_) => rescanned_base_index(fs, dir, bases[at], out[at + 1])?,
		};
	}
	if !out.windows(2).all(|pair| pair[0] < pair[1]) {
		for at in (0..bases.len() - 1).rev() {
			out[at] = rescanned_base_index(fs, dir, bases[at], out[at + 1])?;
		}
	}
	Ok(out)
}

fn rescanned_base_index<F: Filesystem + Open>(
	fs: &F,
	dir: &Path,
	base: LogVersion,
	fallback: LogIndex,
) -> Result<LogIndex, StoreLogError> {
	Ok(match scan(fs, &dir.join(log_name(base)))?.records.first() {
		Some(record) => record.index,
		None => fallback,
	})
}

#[cfg(test)]
pub(crate) fn drain<F: Filesystem + Open + ReadDir, C: ClockNow>(
	partition: &Partition<F, C>,
) -> Result<Vec<Record>, StoreLogError> {
	drain_cursor(&partition.fs, &partition.dir)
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

fn sweep<F: ReadDir + Unlink>(fs: &F, dir: &Path) -> Result<(), StoreLogError> {
	let entries = fs.read_dir(dir)?;
	let bases: HashSet<LogVersion> = entries.iter().filter_map(|path| name_of(path)).filter_map(base_of).collect();
	for path in &entries {
		if path.as_os_str().as_encoded_bytes().ends_with(STAGING_SUFFIX.as_bytes()) {
			remove(fs, path)?;
			continue;
		}
		if let Some(base) = name_of(path).and_then(index_base_of)
			&& !bases.contains(&base)
		{
			remove(fs, path)?;
		}
	}
	Ok(())
}

fn expired<F: Filesystem + Open>(
	fs: &F,
	dir: &Path,
	base: LogVersion,
	deadline: DateTime,
) -> Result<bool, StoreLogError> {
	match header(fs, &dir.join(index_name(base))) {
		Ok(found) => Ok(found.timestamps.is_some_and(|range| range.max <= deadline)),
		Err(error) if rebuildable(&error) => Ok(false),
		Err(error) => Err(error),
	}
}

pub(crate) fn rebuildable(error: &StoreLogError) -> bool {
	matches!(
		error,
		StoreLogError::NotFound(_)
			| StoreLogError::IndexShort { .. }
			| StoreLogError::IndexMagic { .. }
			| StoreLogError::IndexCorrupt(_)
	)
}

fn remove<F: Unlink>(fs: &F, path: &Path) -> Result<(), StoreLogError> {
	match fs.unlink(path) {
		Err(FsError::NotFound(_)) => Ok(()),
		other => Ok(other?),
	}
}

fn discard<F: Unlink>(fs: &F, dir: &Path, base: LogVersion) -> Result<(), StoreLogError> {
	remove(fs, &dir.join(index_name(base)))?;
	remove(fs, &dir.join(log_name(base)))
}

fn rebuild<F: Filesystem + Create + Open + Rename + SyncDir + Unlink>(
	fs: &F,
	dir: &Path,
	config: Config,
	base: LogVersion,
	scan: &Scan,
) -> Result<Index<F>, StoreLogError> {
	let first = scan.records.first().expect("a rebuild without records is discarded, never rebuilt");
	let path = dir.join(index_name(base));
	remove(fs, &path)?;
	let mut index = Index::create(fs, &path, base, first.index, config.index_interval)?;
	let mut at = LogOffset::ZERO;
	for record in &scan.records {
		index.append(record.version, record.index, at)?;
		at = at.advance(record.encoded_len() as u64);
	}
	index.sync()?;
	Ok(index)
}

fn new_pair<F: Filesystem + Create + Open + Rename + SyncDir + Unlink>(
	fs: &F,
	dir: &Path,
	config: Config,
	base: LogVersion,
	base_index: LogIndex,
) -> Result<(Segment<F>, Index<F>), StoreLogError> {
	let segment = Segment::create(fs, &dir.join(log_name(base)), config.segment_bytes)?;
	let index = Index::create(fs, &dir.join(index_name(base)), base, base_index, config.index_interval)?;
	Ok((segment, index))
}

fn last_of<F: Filesystem + Open>(
	fs: &F,
	dir: &Path,
	bases: &[LogVersion],
	active: Option<&Record>,
) -> Result<Option<(LogVersion, LogIndex, Term)>, StoreLogError> {
	if let Some(record) = active {
		return Ok(Some((record.version, record.index, record.term)));
	}
	for base in bases.iter().rev().skip(1) {
		let scanned = scan(fs, &dir.join(log_name(*base)))?;
		if let Some(record) = scanned.records.last() {
			return Ok(Some((record.version, record.index, record.term)));
		}
	}
	Ok(None)
}

fn after(index: LogIndex) -> LogIndex {
	LogIndex::new(index.as_u64() + 1)
}

fn before(index: LogIndex) -> LogIndex {
	LogIndex::new(index.as_u64().saturating_sub(1))
}

fn widen(range: Option<TimestampRange>, timestamp: DateTime) -> Option<TimestampRange> {
	Some(match range {
		None => TimestampRange {
			min: timestamp,
			max: timestamp,
		},
		Some(range) => TimestampRange {
			min: range.min.min(timestamp),
			max: range.max.max(timestamp),
		},
	})
}

#[cfg(test)]
mod tests;

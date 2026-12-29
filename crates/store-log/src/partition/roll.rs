// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::log::{LogIndex, LogOffset, LogVersion, Term, index::TimestampRange, record::Record};
use reifydb_runtime::io::fs::{Create, Filesystem, Mkdir, Open, OpenMut, ReadDir, Rename, SyncDir, Unlink};
use reifydb_value::{byte_size::ByteSize, clock::ClockNow};

use crate::{
	error::StoreLogError,
	index::Index,
	partition::{
		Partition,
		files::{after, before, finish_file, new_pair, remove},
		index_name, log_name,
	},
	reader::clamp,
	segment::{Scan, Segment, Spare, scan},
	vote::Staged,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unfinished {
	pub base: LogVersion,
	pub timestamps: Option<TimestampRange>,
}

impl<F: Filesystem + Create + Mkdir + Open + OpenMut + ReadDir + Rename + SyncDir + Unlink, C: ClockNow>
	Partition<F, C>
{
	pub fn compact_to(&mut self, index: LogIndex) -> Result<Option<Staged>, StoreLogError> {
		let mut state = self.vote.state();
		if index == state.snapshot_index {
			return Ok(None);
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
		Ok(Some(self.vote.stage(state)?))
	}

	pub fn vote_synced(&mut self, staged: &Staged) {
		self.vote.synced(staged);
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

	pub(crate) fn tail(&self) -> Option<(LogIndex, Term)> {
		self.last.or_else(|| {
			let state = self.vote.state();
			(state.snapshot_index != LogIndex::ZERO).then_some((state.snapshot_index, state.snapshot_term))
		})
	}

	pub(crate) fn behind_snapshot(&self) -> Result<bool, StoreLogError> {
		let state = self.vote.state();
		let held = self.last.map(|(index, _)| index).unwrap_or(before(self.base_indexes[0]));
		if held < state.snapshot_index {
			return Ok(true);
		}
		Ok(state.snapshot_index != LogIndex::ZERO
			&& self.record_at(state.snapshot_index)?
				.is_some_and(|record| record.term != state.snapshot_term))
	}

	pub(crate) fn empty_to(&mut self, base_index: LogIndex) -> Result<Scan, StoreLogError> {
		for base in self.bases[1..].iter().rev() {
			remove(&self.fs, &self.dir.join(log_name(*base)))?;
			remove(&self.fs, &self.dir.join(index_name(*base)))?;
		}
		self.bases.truncate(1);
		self.base_indexes.truncate(1);
		self.unfinished = None;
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

	pub(crate) fn must_roll(&self, record: &Record) -> bool {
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

	pub(crate) fn roll(&mut self, base: LogVersion, base_index: LogIndex) -> Result<(), StoreLogError> {
		let ready = if self.unfinished.is_none() {
			self.spare.take()
		} else {
			None
		};
		let (segment, index) = match ready {
			Some(spare) => {
				let old = Unfinished {
					base: self.base(),
					timestamps: self.timestamps,
				};
				self.segment.cut()?;
				let segment = spare.adopt(&self.fs, &self.dir.join(log_name(base)))?;
				let index = Index::create_unsynced(
					&self.fs,
					&self.dir.join(index_name(base)),
					base,
					base_index,
					self.config.index_interval,
				)?;
				self.unfinished = Some(old);
				(segment, index)
			}
			None => {
				if let Some(old) = self.unfinished.take() {
					finish_file(&self.fs, &self.dir, old)?;
				}
				self.seal()?;
				new_pair(&self.fs, &self.dir, self.config, base, base_index)?
			}
		};
		self.segment = segment;
		self.index = index;
		self.bases.push(base);
		self.base_indexes.push(base_index);
		self.timestamps = None;
		self.opened_at = self.clock.now();
		Ok(())
	}

	pub fn segment_bytes(&self) -> ByteSize {
		self.config.segment_bytes
	}

	pub fn wants_spare(&self) -> bool {
		self.spare.is_none()
	}

	pub fn accept_spare(&mut self, spare: Spare<F>) {
		self.spare = Some(spare);
	}

	pub fn unfinished(&self) -> Option<Unfinished> {
		self.unfinished
	}

	pub fn finished(&mut self, base: LogVersion) {
		if self.unfinished.is_some_and(|old| old.base == base) {
			self.unfinished = None;
		}
	}

	pub(crate) fn forget_unfinished(&mut self) {
		let sealed = &self.bases[..self.bases.len() - 1];
		self.unfinished = self.unfinished.filter(|old| sealed.contains(&old.base));
	}
}

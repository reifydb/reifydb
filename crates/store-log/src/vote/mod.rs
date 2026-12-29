// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::{Path, PathBuf};

use reifydb_codec::log::{
	LogIndex, VoteSeq,
	vote::{FILE_BYTES, SLOT_BYTES, SLOTS, State},
};
use reifydb_runtime::io::fs::{Create, Filesystem, Len, Open, OpenMut, Pread, SyncData, SyncDir};

use crate::{
	error::StoreLogError,
	segment::{read_exact, write_all},
};

pub const VOTE_NAMES: [&str; SLOTS] = ["vote.a", "vote.b"];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Staged {
	pub path: PathBuf,
	pub seq: VoteSeq,
}

pub struct Vote<F: Filesystem> {
	dir: PathBuf,
	files: [F::FileMut; SLOTS],
	state: State,
	seq: VoteSeq,
	next: usize,
	pending: Option<Staged>,
}

impl<F: Filesystem> Vote<F> {
	pub fn create(fs: &F, dir: &Path) -> Result<Self, StoreLogError>
	where
		F: Create + SyncDir,
	{
		let seq = VoteSeq::FIRST.next();
		let second = fresh(fs, dir, 1, VoteSeq::FIRST)?;
		let first = fresh(fs, dir, 0, seq)?;
		fs.sync_dir(dir)?;
		Ok(Self {
			dir: dir.to_path_buf(),
			files: [first, second],
			state: State::EMPTY,
			seq,
			next: 1,
			pending: None,
		})
	}

	pub fn open(fs: &F, dir: &Path) -> Result<Self, StoreLogError>
	where
		F: OpenMut,
	{
		let files = [fs.open_mut(&dir.join(VOTE_NAMES[0]))?, fs.open_mut(&dir.join(VOTE_NAMES[1]))?];
		let (state, seq, winner) = pick(&files, dir)?;
		Ok(Self {
			dir: dir.to_path_buf(),
			files,
			state,
			seq,
			next: (winner + 1) % SLOTS,
			pending: None,
		})
	}

	pub fn save(&mut self, state: State) -> Result<(), StoreLogError> {
		let staged = self.stage(state)?;
		self.settle()?;
		debug_assert!(self.pending.is_none(), "saved vote {staged:?} is still marked unsynced");
		Ok(())
	}

	pub fn stage(&mut self, state: State) -> Result<Staged, StoreLogError> {
		self.settle()?;
		let seq = self.seq.next();
		let path = self.dir.join(VOTE_NAMES[self.next]);
		write_all(&self.files[self.next], &path, 0, &state.encode(seq))?;
		self.state = state;
		self.seq = seq;
		self.next = (self.next + 1) % SLOTS;
		let staged = Staged {
			path,
			seq,
		};
		self.pending = Some(staged.clone());
		Ok(staged)
	}

	pub fn synced(&mut self, staged: &Staged) {
		if self.pending.as_ref() == Some(staged) {
			self.pending = None;
		}
	}

	fn settle(&mut self) -> Result<(), StoreLogError> {
		if self.pending.is_some() {
			self.files[(self.next + SLOTS - 1) % SLOTS].sync_data()?;
			self.pending = None;
		}
		Ok(())
	}

	pub fn advance(&mut self, commit_index: LogIndex) {
		self.state.commit_index = commit_index;
	}

	pub fn state(&self) -> State {
		self.state
	}

	pub fn seq(&self) -> VoteSeq {
		self.seq
	}

	pub fn dir(&self) -> &Path {
		&self.dir
	}
}

pub fn read<F: Open>(fs: &F, dir: &Path) -> Result<State, StoreLogError> {
	let files = [fs.open(&dir.join(VOTE_NAMES[0]))?, fs.open(&dir.join(VOTE_NAMES[1]))?];
	Ok(pick(&files, dir)?.0)
}

fn fresh<F: Filesystem + Create>(fs: &F, dir: &Path, at: usize, seq: VoteSeq) -> Result<F::FileMut, StoreLogError> {
	let path = dir.join(VOTE_NAMES[at]);
	let file = fs.create(&path, FILE_BYTES as u64)?;
	write_all(&file, &path, 0, &State::EMPTY.encode(seq))?;
	file.sync_data()?;
	Ok(file)
}

enum Slot {
	Valid(State, VoteSeq),
	Short(u64),
	Corrupt,
}

fn pick<H: Pread + Len>(files: &[H; SLOTS], dir: &Path) -> Result<(State, VoteSeq, usize), StoreLogError> {
	let mut best: Option<(State, VoteSeq, usize)> = None;
	let mut short: Option<u64> = None;
	for (at, file) in files.iter().enumerate() {
		match slot(file)? {
			Slot::Valid(state, seq) => {
				if best.is_none_or(|(_, found, _)| seq > found) {
					best = Some((state, seq, at));
				}
			}
			Slot::Short(len) => short = Some(short.map_or(len, |found: u64| found.min(len))),
			Slot::Corrupt => {}
		}
	}
	match (best, short) {
		(Some(found), _) => Ok(found),
		(None, Some(len)) => Err(StoreLogError::VoteShort {
			path: dir.to_path_buf(),
			len,
		}),
		(None, None) => Err(StoreLogError::VoteCorrupt {
			path: dir.to_path_buf(),
		}),
	}
}

fn slot<H: Pread + Len>(file: &H) -> Result<Slot, StoreLogError> {
	let len = file.len()?;
	if len < FILE_BYTES as u64 {
		return Ok(Slot::Short(len));
	}
	let mut raw = [0u8; SLOT_BYTES];
	if !read_exact(file, 0, &mut raw)? {
		return Ok(Slot::Short(len));
	}
	Ok(match State::decode(&raw) {
		Some((state, seq)) => Slot::Valid(state, seq),
		None => Slot::Corrupt,
	})
}

#[cfg(test)]
mod tests;

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::{Path, PathBuf};

use reifydb_codec::log::{LogIndex, LogOffset, LogVersion, Term, record::Record};
use reifydb_runtime::{
	fatal::{
		fatal, is_armed,
		report::{FatalKind, FatalReport},
	},
	io::fs::{Create, Filesystem, Mkdir, Open, OpenMut, ReadDir, Rename, SyncDir, Unlink},
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
		mutex::{Mutex, MutexGuard},
	},
};
use reifydb_value::clock::ClockNow;

use crate::{
	error::StoreLogError,
	partition::{Partition, files::finish_file, index_name, log_name},
	segment::{Spare, sync_path},
};

struct State<F: Filesystem, C: ClockNow> {
	partition: Partition<F, C>,
	written: Option<LogVersion>,
	durable: Option<LogVersion>,
	active: PathBuf,
	active_base: LogVersion,
	stopped: bool,
	writes: u64,
	synced: u64,
}

struct Inner<F: Filesystem, C: ClockNow> {
	fs: F,
	state: Mutex<State<F, C>>,
	switched: AtomicBool,
}

pub struct Writer<F: Filesystem, C: ClockNow> {
	inner: Arc<Inner<F, C>>,
}

impl<F, C> Writer<F, C>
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
	C: ClockNow + Send + 'static,
	Partition<F, C>: Send,
{
	pub fn detached(fs: F, partition: Partition<F, C>) -> Self {
		let active = active_of(&partition);
		let active_base = partition.base();
		let durable = partition.head();
		Self {
			inner: Arc::new(Inner {
				fs,
				state: Mutex::new(State {
					partition,
					written: durable,
					durable,
					active,
					active_base,
					stopped: false,
					writes: 1,
					synced: 0,
				}),
				switched: AtomicBool::new(false),
			}),
		}
	}

	pub fn commit(&self, record: &Record) -> Result<LogOffset, StoreLogError> {
		let mut state = self.inner.state.lock();
		if state.stopped {
			return Err(stopped_error(&state));
		}
		if let Some(head) = state.partition.head()
			&& record.version <= head
		{
			return Err(StoreLogError::OutOfOrder {
				dir: state.partition.dir().to_path_buf(),
				head,
				found: record.version,
			});
		}
		state.writes += 1;
		let offset = state.partition.append(record)?;
		state.written = Some(record.version);
		if state.partition.base() != state.active_base {
			self.inner.switched.store(true, Ordering::Release);
		}
		refresh_active(&mut state);
		Ok(offset)
	}

	pub fn flush(&self) -> Result<(), StoreLogError> {
		let (path, mark, writes, owed, dir, index) = {
			let state = self.inner.state.lock();
			let owed = state.partition.unfinished();
			if state.synced == state.writes && !state.stopped && owed.is_none() {
				return Ok(());
			}
			let dir = state.partition.dir().to_path_buf();
			let index = dir.join(index_name(state.partition.base()));
			(state.active.clone(), state.written, state.writes, owed, dir, index)
		};
		let synced = match owed {
			Some(old) => finish_file(&self.inner.fs, &dir, old)
				.and_then(|()| sync_path(&self.inner.fs, &index))
				.and_then(|()| Ok(self.inner.fs.sync_dir(&dir)?))
				.and_then(|()| sync_path(&self.inner.fs, &path)),
			None => sync_path(&self.inner.fs, &path),
		};
		if let Err(error) = synced {
			terminate(&self.inner, &path, error);
			return Err(stopped_error(&self.inner.state.lock()));
		}
		let mut state = self.inner.state.lock();
		state.synced = state.synced.max(writes);
		state.durable = state.durable.max(mark);
		if let Some(old) = owed {
			state.partition.finished(old.base);
		}
		Ok(())
	}

	pub fn take_switched(&self) -> bool {
		self.inner.switched.swap(false, Ordering::AcqRel)
	}

	pub fn prepare(&self) -> Result<(), StoreLogError> {
		let (dir, capacity) = {
			let state = self.inner.state.lock();
			if state.stopped {
				return Err(stopped_error(&state));
			}
			if !state.partition.wants_spare() {
				return Ok(());
			}
			(state.partition.dir().to_path_buf(), state.partition.segment_bytes())
		};
		let spare = Spare::create(&self.inner.fs, &dir, capacity)?;
		self.inner.state.lock().partition.accept_spare(spare);
		Ok(())
	}

	pub fn durable(&self) -> Option<LogVersion> {
		self.inner.state.lock().durable
	}

	pub fn written(&self) -> Option<LogVersion> {
		self.inner.state.lock().written
	}

	pub fn truncate_from(&self, index: LogIndex) -> Result<(), StoreLogError> {
		self.cut(|partition| partition.truncate_from(index))
	}

	pub fn rebase(&self, index: LogIndex, term: Term) -> Result<(), StoreLogError> {
		self.cut(|partition| partition.rebase(index, term))
	}

	fn cut(
		&self,
		act: impl FnOnce(&mut Partition<F, C>) -> Result<(), StoreLogError>,
	) -> Result<(), StoreLogError> {
		let mut state = self.inner.state.lock();
		if state.stopped {
			return Err(stopped_error(&state));
		}
		state.writes += 1;
		act(&mut state.partition)?;
		let head = state.partition.head();
		state.written = head;
		state.durable = state.durable.min(head);
		refresh_active(&mut state);
		Ok(())
	}

	pub fn read<R>(&self, act: impl FnOnce(&Partition<F, C>) -> R) -> R {
		let state = self.inner.state.lock();
		act(&state.partition)
	}

	pub fn maintain<R>(&self, act: impl FnOnce(&mut Partition<F, C>) -> R) -> R {
		let mut state = self.inner.state.lock();
		act(&mut state.partition)
	}
}

fn terminate<F: Filesystem, C: ClockNow>(inner: &Inner<F, C>, path: &Path, error: StoreLogError) {
	let report = FatalReport::new(FatalKind::Error, format!("{error}"))
		.component("log writer")
		.with("segment", path.display().to_string());
	if is_armed() {
		fatal(report);
	}
	inner.state.lock().stopped = true;
}

fn refresh_active<F, C>(state: &mut State<F, C>)
where
	F: Filesystem + Create + Mkdir + Open + OpenMut + ReadDir + Rename + SyncDir + Unlink,
	C: ClockNow,
{
	let base = state.partition.base();
	if base != state.active_base {
		state.active = active_of(&state.partition);
		state.active_base = base;
	}
}

fn active_of<F, C>(partition: &Partition<F, C>) -> PathBuf
where
	F: Filesystem + Create + Mkdir + Open + OpenMut + ReadDir + Rename + SyncDir + Unlink,
	C: ClockNow,
{
	partition.dir().join(log_name(partition.base()))
}

fn stopped_error<F: Filesystem, C: ClockNow>(state: &MutexGuard<'_, State<F, C>>) -> StoreLogError {
	StoreLogError::Io {
		path: state.active.clone(),
		message: "the log writer stopped after a failed flush".to_string(),
	}
}

#[cfg(test)]
mod tests;

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, VecDeque},
	marker::PhantomData,
	mem::take,
};

use reifydb_codec::log::{LogIndex, RecordKind, Term, record::Record};
use reifydb_core::wal::{lsn::Lsn, sync::WalMode};
use reifydb_runtime::{
	actor::{
		mailbox::{ActorRef, SendError},
		system::{ActorHandle, ActorSpawner},
	},
	sync::{Arc, mutex::Mutex},
};
use reifydb_store_log::{error::StoreLogError, segment::Scan};
use reifydb_value::{byte_size::ByteSize, reifydb_assertions, value::datetime::DateTime};

use crate::{
	body::Body,
	cursors::Cursors,
	device::{Append, Flush, Mark, ReadFrom, Reclaim, Roll},
	error::WalError,
	log_floor::LogFloor,
	recovered::Recovered,
	replay::Replay,
	roll::{RollActor, RollMessage},
	sync::{SyncActor, SyncMessage},
	write::{WriteActor, WriteMessage},
};

pub const QUEUE_LIMIT: ByteSize = ByteSize::from_mib(64);

pub struct Wal<T, L>(Arc<Inner<T, L>>);

struct Inner<T, L> {
	device: L,
	appender: Mutex<Appender>,
	pending: Mutex<Pending>,
	drain: Mutex<()>,
	progress: Mutex<Progress>,
	held: Mutex<BTreeSet<String>>,
	roll: Mutex<Option<(ActorRef<RollMessage>, ActorSpawner)>>,
	write: Mutex<Option<(ActorRef<WriteMessage>, ActorSpawner)>>,
	mode: WalMode,
	body: PhantomData<T>,
}

#[derive(Default)]
struct Pending {
	records: VecDeque<Record>,
	bytes: ByteSize,
}

struct Appender {
	last: Option<Lsn>,
}

struct Progress {
	durable: Option<Lsn>,
	written: Option<Lsn>,
	failed: Option<WalError>,
}

impl<T, L> Clone for Wal<T, L> {
	fn clone(&self) -> Self {
		Self(Arc::clone(&self.0))
	}
}

impl<T: Body, L: Append + Flush + ReadFrom + Reclaim + Mark> Wal<T, L> {
	pub fn open(device: L, scans: Vec<Scan>, mode: WalMode) -> Result<(Self, Recovered), WalError> {
		if let WalMode::Async {
			interval,
		} = mode && !interval.is_positive()
		{
			return Err(WalError::NonPositiveInterval(interval));
		}
		let [scan] = scans.as_slice() else {
			return Err(WalError::Partitions {
				found: scans.len() as u32,
			});
		};
		let stop = scan.stop;
		let head = device.head()?.and_then(Lsn::from_version);
		let durable = device.durable()?.and_then(Lsn::from_version);
		let start = device.start()?.and_then(Lsn::from_version);
		let floors =
			device.readers()?.into_iter().map(|(name, hint)| (name, Lsn::from_version(hint))).collect();
		let wal = Self(Arc::new(Inner {
			device,
			appender: Mutex::new(Appender {
				last: head,
			}),
			pending: Mutex::new(Pending::default()),
			drain: Mutex::new(()),
			progress: Mutex::new(Progress {
				durable,
				written: head,
				failed: None,
			}),
			held: Mutex::new(BTreeSet::new()),
			roll: Mutex::new(None),
			write: Mutex::new(None),
			mode,
			body: PhantomData,
		}));
		Ok((
			wal,
			Recovered {
				head,
				durable,
				start,
				floors,
				stop,
			},
		))
	}
}

impl<T, L> Wal<T, L> {
	pub fn mode(&self) -> WalMode {
		self.0.mode
	}

	pub fn device(&self) -> &L {
		&self.0.device
	}

	pub(crate) fn release(&self, name: &str) {
		self.0.held.lock().remove(name);
	}

	pub(crate) fn durable_mark(&self) -> Option<Lsn> {
		self.0.progress.lock().durable
	}

	pub fn appended(&self) -> Option<Lsn> {
		self.0.appender.lock().last
	}

	pub fn written(&self) -> Option<Lsn> {
		self.0.progress.lock().written
	}

	fn check_failed(&self) -> Result<Option<Lsn>, WalError> {
		let progress = self.0.progress.lock();
		match &progress.failed {
			Some(failed) => Err(failed.clone()),
			None => Ok(progress.written),
		}
	}

	fn raise_written(&self, lsn: Lsn) -> Option<Lsn> {
		let mut progress = self.0.progress.lock();
		progress.written = progress.written.max(Some(lsn));
		progress.written
	}

	fn fail(&self, error: WalError) -> WalError {
		self.0.progress.lock().failed.get_or_insert(error).clone()
	}

	fn wake(&self) {
		let write = self.0.write.lock();
		let Some((actor, spawner)) = write.as_ref() else {
			return;
		};
		match actor.send(WriteMessage::Appended) {
			Ok(()) | Err(SendError::Full(_)) => {}
			Err(SendError::Closed(_)) => {
				let shutting_down =
					spawner.cancellation_token().is_none_or(|token| token.is_cancelled());
				assert!(
					shutting_down,
					"the wal write actor is gone while the system is running, so appended records stay in \
					 memory until the next sync and a crash loses them"
				);
			}
		}
	}

	fn switched(&self) {
		let roll = self.0.roll.lock();
		let Some((actor, spawner)) = roll.as_ref() else {
			return;
		};
		match actor.send(RollMessage::Switched) {
			Ok(()) | Err(SendError::Full(_)) => {}
			Err(SendError::Closed(_)) => {
				let shutting_down =
					spawner.cancellation_token().is_none_or(|token| token.is_cancelled());
				assert!(
					shutting_down,
					"the wal roll actor is gone while the system is running, so no log file gets a spare \
					 and every file switch syncs to disk while all commits wait"
				);
			}
		}
	}
}

impl<T: Body, L: Append + Roll> Wal<T, L> {
	pub(crate) fn drain(&self) -> Result<Option<Lsn>, WalError> {
		let draining = self.0.drain.lock();
		let mut written = self.check_failed()?;
		let batch = take(&mut *self.0.pending.lock()).records;
		if batch.is_empty() {
			return Ok(written);
		}
		for record in &batch {
			self.0.device.append(record).map_err(|error| self.fail(error))?;
			written = self.raise_written(Lsn::new(record.version.as_u64()));
		}
		let switched = self.0.device.take_switched().map_err(|error| self.fail(error))?;
		drop(draining);
		if switched {
			self.switched();
		}
		Ok(written)
	}

	pub fn relieve(&self) -> Result<(), WalError> {
		let queued = self.0.pending.lock().bytes;
		if queued > QUEUE_LIMIT {
			self.drain()?;
		}
		Ok(())
	}
}

impl<T, L: Mark> Wal<T, L> {
	pub fn floor(&self, name: &str) -> Result<LogFloor<T, L>, WalError> {
		if !self.0.held.lock().insert(name.to_string()) {
			return Err(WalError::FloorHeld(name.to_string()));
		}
		match self.position_of(name) {
			Ok(position) => Ok(LogFloor::new(self.clone(), name.to_string(), position)),
			Err(error) => {
				self.release(name);
				Err(error)
			}
		}
	}

	fn position_of(&self, name: &str) -> Result<Option<Lsn>, WalError> {
		match self.0.device.register(name) {
			Ok(()) => return Ok(None),
			Err(WalError::Log(StoreLogError::AlreadyExists(_))) => {}
			Err(error) => return Err(error),
		}
		let stored = self.0.device.readers()?.into_iter().find(|(id, _)| id == name).map(|(_, hint)| hint);
		Ok(stored.and_then(Lsn::from_version))
	}
}

impl<T, L: Reclaim + Mark> Wal<T, L> {
	pub fn gc(&self) -> Result<Option<Lsn>, WalError> {
		let lowest =
			self.0.device.readers()?.into_iter().map(|(_, hint)| Lsn::from_version(hint)).min().flatten();
		if let Some(lowest) = lowest {
			reifydb_assertions! {
				let appended = self.0.appender.lock().last;
				assert!(
					appended.is_some_and(|last| lowest <= last),
					"the lowest log floor is past the last appended lsn, so gc would drop every sealed \
					 segment under a reader position no record ever had (log_floor={lowest:?}, \
					 appended={appended:?})"
				);
			}
			let ceiling = LogIndex::from(lowest).max(self.0.device.committed()?);
			self.0.device.drop_below(ceiling)?;
		}
		self.start()
	}

	pub fn cursors(&self) -> Result<Cursors, WalError> {
		let appended = self.0.appender.lock().last;
		let durable = self.0.progress.lock().durable;
		let floors =
			self.0.device
				.readers()?
				.into_iter()
				.map(|(name, hint)| (name, Lsn::from_version(hint)))
				.collect();
		Ok(Cursors {
			appended,
			durable,
			start: self.start()?,
			floors,
			bytes: self.0.device.bytes()?,
		})
	}

	fn start(&self) -> Result<Option<Lsn>, WalError> {
		let stored = || Ok(self.0.device.start()?.and_then(Lsn::from_version));
		if let Some(start) = stored()? {
			return Ok(Some(start));
		}
		if self.0.mode == WalMode::Off || self.written().is_some() {
			return stored();
		}
		Ok(self.appended().map(|_| Lsn::FIRST))
	}
}

impl<T: Body, L: ReadFrom + Append + Roll> Wal<T, L> {
	pub fn replay(&self, from: Lsn) -> Result<Replay<'_, T, L>, WalError> {
		self.drain()?;
		match self.0.device.read_from(from.into()) {
			Ok(cursor) => Ok(Replay::new(cursor)),
			Err(WalError::Log(StoreLogError::Purged {
				oldest,
				..
			})) => Err(WalError::Purged {
				requested: from,
				oldest: Lsn::from_version(oldest).unwrap_or(Lsn::FIRST),
			}),
			Err(error) => Err(error),
		}
	}
}

impl<T: Body, L: Append + Flush + Roll> Wal<T, L> {
	pub fn append(&self, at: DateTime, body: &T) -> Result<Lsn, WalError> {
		let mut payload = Vec::new();
		body.encode(&mut payload);
		self.append_encoded(at, body.kind(), payload)
	}

	pub fn append_encoded(&self, at: DateTime, kind: u32, payload: Vec<u8>) -> Result<Lsn, WalError> {
		self.check_failed()?;
		let lsn = {
			let mut appender = self.0.appender.lock();
			let lsn = match appender.last {
				None => Lsn::FIRST,
				Some(last) => Lsn::new(last.as_u64() + 1),
			};
			reifydb_assertions! {
				assert!(
					appender.last.is_none_or(|last| lsn.as_u64() == last.as_u64() + 1),
					"the next lsn is not one past the last appended one, so a gap or a reuse in \
					 the lsn sequence lets replay read a record under a version another record \
					 already claimed (next lsn={lsn:?}, last appended={:?})",
					appender.last
				);
			}
			let record =
				Record::new(lsn.into(), lsn.into(), Term::new(0), at, RecordKind::new(kind), payload);
			if self.0.mode == WalMode::Off {
				self.0.device.append(&record)?;
				self.raise_written(lsn);
			} else {
				let mut pending = self.0.pending.lock();
				pending.bytes = pending.bytes + ByteSize::from_bytes(record.encoded_len() as u64);
				pending.records.push_back(record);
			}
			appender.last = Some(lsn);
			lsn
		};
		self.wake();
		Ok(lsn)
	}
}

impl<T: Body, L: Append + Flush + Roll> Wal<T, L> {
	pub fn sync(&self) -> Result<Option<Lsn>, WalError> {
		self.drain()?;
		let outcome = self.0.device.flush().and_then(|()| self.0.device.durable());
		let found = match outcome {
			Ok(found) => found.and_then(Lsn::from_version),
			Err(error) => return Err(self.fail(error)),
		};
		reifydb_assertions! {
			let appended = self.0.appender.lock().last;
			assert!(
				found <= appended,
				"the durable mark passed the last appended lsn, so a flush claims a record durable \
				 that was never framed (durable={found:?}, appended={appended:?})"
			);
		}
		let mut progress = self.0.progress.lock();
		progress.durable = progress.durable.max(found);
		progress.written = progress.written.max(found);
		Ok(progress.durable)
	}

	pub fn durable(&self) -> Option<Lsn> {
		self.0.progress.lock().durable
	}
}

impl<T: Body + Send + Sync + 'static, L: Append + Flush + Roll> Wal<T, L> {
	pub fn spawn_sync(&self, spawner: &ActorSpawner) -> Option<ActorHandle<SyncMessage>> {
		match self.mode() {
			WalMode::Async {
				interval,
			} => Some(spawner.spawn_wal("wal-sync", SyncActor::new(self.clone(), interval))),
			WalMode::Sync | WalMode::CheckpointSync | WalMode::Off => None,
		}
	}
}

impl<T: Body + Send + Sync + 'static, L: Append + Flush + Roll> Wal<T, L> {
	pub fn spawn_roll(&self, spawner: &ActorSpawner) -> Option<ActorHandle<RollMessage>> {
		match self.mode() {
			WalMode::Async {
				..
			}
			| WalMode::Sync => {
				let handle = spawner.spawn_wal("wal-roll", RollActor::new(self.clone()));
				*self.0.roll.lock() = Some((handle.actor_ref().clone(), spawner.clone()));
				Some(handle)
			}
			WalMode::CheckpointSync | WalMode::Off => None,
		}
	}
}

impl<T: Body + Send + Sync + 'static, L: Append + Flush + Roll> Wal<T, L> {
	pub fn spawn_write(&self, spawner: &ActorSpawner) -> Option<ActorHandle<WriteMessage>> {
		match self.mode() {
			WalMode::Async {
				..
			}
			| WalMode::Sync
			| WalMode::CheckpointSync => {
				let handle = spawner.spawn_wal("wal-write", WriteActor::new(self.clone()));
				*self.0.write.lock() = Some((handle.actor_ref().clone(), spawner.clone()));
				self.wake();
				Some(handle)
			}
			WalMode::Off => None,
		}
	}
}

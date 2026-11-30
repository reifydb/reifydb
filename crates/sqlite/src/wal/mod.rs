// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::{Cell, RefCell},
	collections::VecDeque,
	ffi::{c_char, c_int, c_void},
	ops::Deref,
	ptr,
	sync::{
		Arc,
		atomic::{AtomicU32, AtomicU64, Ordering},
	},
};

use rusqlite::{Connection, ffi};

use crate::error::SqliteError;

pub struct WalConnection {
	conn: Connection,
	frames: Box<AtomicU32>,
	threshold: Cell<u32>,
	markers: RefCell<VecDeque<(u32, u64)>>,
	progress: WalProgress,
}

impl WalConnection {
	pub fn new(conn: Connection, threshold: u32) -> Result<Self, SqliteError> {
		conn.pragma_update(None, "wal_autocheckpoint", 0).map_err(|source| SqliteError::Pragma {
			name: "wal_autocheckpoint".into(),
			source,
		})?;
		let frames = Box::new(AtomicU32::new(0));
		// SAFETY: the handle belongs to `conn`, which is open; the context points into the heap
		// allocation of `frames`, whose address is stable and which `Drop` keeps alive until the hook
		// is unregistered; the hook is registered on the only connection that can reach it, because
		// `WalConnection` never hands out `&mut Connection` or the connection by value.
		unsafe {
			ffi::sqlite3_wal_hook(
				conn.handle(),
				Some(record_frames),
				&*frames as *const AtomicU32 as *mut c_void,
			);
		}
		Ok(Self {
			conn,
			frames,
			threshold: Cell::new(threshold),
			markers: RefCell::new(VecDeque::new()),
			progress: WalProgress(Arc::new(AtomicU64::new(0))),
		})
	}

	pub fn committed(&self, marker: u64) {
		assert!(marker != u64::MAX, "wal marker u64::MAX is reserved and cannot be recorded");
		self.markers.borrow_mut().push_back((self.frames.load(Ordering::Acquire), marker));
	}

	pub fn checkpoint_if_due(&self) -> Result<(), SqliteError> {
		if self.frames.load(Ordering::Acquire) < self.threshold.get() {
			return Ok(());
		}
		self.checkpoint("PRAGMA wal_checkpoint(PASSIVE)")
	}

	pub fn shutdown(&self) -> Result<(), SqliteError> {
		self.checkpoint("PRAGMA wal_checkpoint(TRUNCATE)")?;
		self.conn.pragma_update(None, "cache_size", 0).map_err(|source| SqliteError::Pragma {
			name: "cache_size".into(),
			source,
		})
	}

	pub fn set_threshold(&self, frames: u32) {
		self.threshold.set(frames);
	}

	pub fn progress(&self) -> WalProgress {
		self.progress.clone()
	}

	fn checkpoint(&self, statement: &str) -> Result<(), SqliteError> {
		let (log, done) = self
			.conn
			.query_row(statement, [], |row| Ok((row.get::<_, i64>(1)?, row.get::<_, i64>(2)?)))
			.map_err(|source| SqliteError::Checkpoint {
				source,
			})?;
		self.advance(log, done);
		Ok(())
	}

	fn advance(&self, log: i64, done: i64) {
		if log < 0 {
			return;
		}
		let mut markers = self.markers.borrow_mut();
		let mut covered = None;
		while let Some(&(end, marker)) = markers.front() {
			if done != log && i64::from(end) > done {
				break;
			}
			covered = Some(marker);
			markers.pop_front();
		}
		if let Some(marker) = covered {
			self.progress.0.store(marker + 1, Ordering::Release);
		}
	}
}

impl Deref for WalConnection {
	type Target = Connection;

	fn deref(&self) -> &Connection {
		&self.conn
	}
}

impl Drop for WalConnection {
	fn drop(&mut self) {
		// SAFETY: `conn` is still open here because fields drop after this body; clearing the hook
		// before `frames` is freed means SQLite never calls back into a dangling context.
		unsafe {
			ffi::sqlite3_wal_hook(self.conn.handle(), None, ptr::null_mut());
		}
	}
}

#[derive(Clone)]
pub struct WalProgress(Arc<AtomicU64>);

impl WalProgress {
	pub fn checkpointed_through(&self) -> Option<u64> {
		match self.0.load(Ordering::Acquire) {
			0 => None,
			stored => Some(stored - 1),
		}
	}
}

// SAFETY: SQLite calls this only while the hook is registered, and `WalConnection::new` registers it
// with a context pointing at a live `AtomicU32` that outlives the registration.
unsafe extern "C" fn record_frames(
	context: *mut c_void,
	_db: *mut ffi::sqlite3,
	_name: *const c_char,
	frames: c_int,
) -> c_int {
	// SAFETY: see the function contract above; the pointer is non-null and aligned for `AtomicU32`.
	let frames_seen = unsafe { &*(context as *const AtomicU32) };
	frames_seen.store(frames.max(0) as u32, Ordering::Release);
	ffi::SQLITE_OK
}

#[cfg(test)]
mod tests;

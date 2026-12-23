// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicUsize, Ordering};

use reifydb_runtime::sync::mutex::{Mutex, MutexGuard};
use reifydb_value::value::duration::Duration;
use rusqlite::Connection;

use crate::{
	SqliteConfig,
	connection::{connect, convert_flags, resolve_db_path},
	pragma,
};

const BUSY_TIMEOUT: Duration = Duration::from_milliseconds_const(200);

pub struct OpenMessages {
	pub connect: &'static str,
	pub pragmas: &'static str,
	pub busy_timeout: &'static str,
	pub read_connect: &'static str,
	pub read_pragmas: &'static str,
	pub read_busy_timeout: &'static str,
}

pub fn open(config: &SqliteConfig, file_name: &str, messages: &OpenMessages) -> (Connection, ReadPool) {
	let path = resolve_db_path(config.path.clone(), file_name);
	let flags = convert_flags(&config.flags);

	let conn = connect(&path, flags).expect(messages.connect);
	pragma::apply(&conn, config).expect(messages.pragmas);
	conn.busy_timeout(BUSY_TIMEOUT.to_std()).expect(messages.busy_timeout);

	let pool_size = config.read_pool_size.max(1) as usize;
	let mut readers = Vec::with_capacity(pool_size);
	for _ in 0..pool_size {
		let reader = connect(&path, flags).expect(messages.read_connect);
		pragma::apply_read_only(&reader, config).expect(messages.read_pragmas);
		reader.busy_timeout(BUSY_TIMEOUT.to_std()).expect(messages.read_busy_timeout);
		readers.push(reader);
	}

	(conn, ReadPool::new(readers))
}

pub struct ReadPool {
	pub(crate) conns: Vec<Mutex<Option<Connection>>>,
	next: AtomicUsize,
}

impl ReadPool {
	pub fn new(conns: Vec<Connection>) -> Self {
		Self {
			conns: conns.into_iter().map(|conn| Mutex::new(Some(conn))).collect(),
			next: AtomicUsize::new(0),
		}
	}

	pub fn is_empty(&self) -> bool {
		self.conns.is_empty()
	}

	pub fn acquire(&self) -> MutexGuard<'_, Option<Connection>> {
		let n = self.conns.len();
		let start = self.next.fetch_add(1, Ordering::Relaxed) % n;
		for i in 0..n {
			if let Some(guard) = self.conns[(start + i) % n].try_lock() {
				return guard;
			}
		}
		self.conns[start].lock()
	}

	pub fn shutdown(&self) {
		for slot in &self.conns {
			drop(slot.lock().take());
		}
	}
}

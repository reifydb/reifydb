// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod checkpoint;
mod enumerate;
mod flush;
pub mod metrics;
pub(crate) mod operator_queue;
mod registry;
mod route;
mod sample;
pub mod schema;
pub mod sql;
mod state;
pub mod typed;

use std::sync::{
	Arc,
	atomic::{AtomicBool, AtomicU64, Ordering},
};

use reifydb_core::metrics::collect::MetricsCollector;
use reifydb_runtime::{
	shutdown::{Shutdown, ShutdownErrors},
	sync::mutex::{Mutex, MutexGuard},
};
#[cfg(not(target_arch = "wasm32"))]
use reifydb_sqlite::{SqliteConfig, SqliteTempPathGuard};
use reifydb_store::sqlite::{OpenMessages, open, pool::ReadPool, sample::Samples};
use reifydb_value::error::ValueError;
use rusqlite::Connection;
use tracing::instrument;

use crate::persistent::sqlite::{registry::TableRegistry, sample::OperatorSample, schema::ensure_schema};

const OPEN_MESSAGES: OpenMessages = OpenMessages {
	connect: "operator state database could not be opened",
	pragmas: "operator state pragmas could not be applied",
	busy_timeout: "operator state busy timeout could not be set",
	read_connect: "operator state read connection could not be opened",
	read_pragmas: "operator state read pragmas could not be applied",
	read_busy_timeout: "operator state read busy timeout could not be set",
};

#[derive(Clone)]
pub struct SqlitePersistent {
	inner: Arc<StoreInner>,
	/// Created once so that every call to `metrics_collectors` hands out the same collector.
	collector: Arc<dyn MetricsCollector>,
}

pub(crate) struct StoreInner {
	conn: Mutex<Option<Connection>>,
	readers: ReadPool,
	tables: TableRegistry,
	cache_hits: AtomicU64,
	cache_misses: AtomicU64,
	state_written: AtomicBool,
	samples: Mutex<Samples<OperatorSample>>,
}

impl SqlitePersistent {
	pub fn in_memory() -> (Self, SqliteTempPathGuard) {
		let (config, guard) = SqliteConfig::in_memory();
		(Self::new(config), guard)
	}

	#[cfg(not(target_arch = "wasm32"))]
	#[instrument(name = "store::operator::persistent::sqlite::new", level = "debug", skip(config), fields(
		db_path = ?config.path,
		page_size = config.page_size.as_ref().map(|size| size.as_bytes()),
		read_pool_size = config.read_pool_size
	))]
	pub fn new(config: SqliteConfig) -> Self {
		let (conn, readers) = open(&config, "operator.db", &OPEN_MESSAGES);
		Self::with_connections(conn, readers)
	}

	fn with_connections(conn: Connection, readers: ReadPool) -> Self {
		ensure_schema(&conn);
		let tables = TableRegistry::load(&conn);
		let state_written = !tables.is_empty();
		let samples = Samples::load(&conn);
		let inner = Arc::new(StoreInner {
			conn: Mutex::new(Some(conn)),
			readers,
			tables,
			cache_hits: AtomicU64::new(0),
			cache_misses: AtomicU64::new(0),
			state_written: AtomicBool::new(state_written),
			samples: Mutex::new(samples),
		});
		Self {
			collector: metrics::page_cache_collector(inner.clone()),
			inner,
		}
	}

	fn read_conn(&self) -> MutexGuard<'_, Option<Connection>> {
		if self.inner.readers.is_empty() {
			return self.inner.conn.lock();
		}
		self.inner.readers.acquire()
	}

	fn state_written(&self) -> bool {
		self.inner.state_written.load(Ordering::Acquire)
	}

	fn mark_state_written(&self) {
		self.inner.state_written.store(true, Ordering::Release);
	}

	pub fn estimated_rows(&self) -> u64 {
		self.inner.samples.lock().estimates().map(|((), rows, _)| rows.as_u64()).sum()
	}

	pub fn set_checkpoint_threshold(&self, frames: u32) {
		let guard = self.inner.conn.lock();
		let conn = guard.as_ref().expect("operator state wal_autocheckpoint ran without an open connection");
		conn.pragma_update(None, "wal_autocheckpoint", frames)
			.expect("operator state wal_autocheckpoint pragma could not be applied");
	}
}

impl Shutdown for SqlitePersistent {
	fn shutdown(&self) -> Result<(), ValueError> {
		let mut errors = ShutdownErrors::new("operator store");
		self.inner.readers.shutdown();
		if let Some(conn) = self.inner.conn.lock().take()
			&& let Err((_, err)) = conn.close()
		{
			errors.fail("sqlite close", err);
		}
		errors.finish()
	}
}

#[cfg(test)]
mod tests;

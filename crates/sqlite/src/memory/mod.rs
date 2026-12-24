// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	os::raw::c_int,
	sync::atomic::{AtomicU64, Ordering},
};

use reifydb_model::metrics::page_cache::PageCacheMetrics;
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_value::{byte_size::ByteSize, count::Count};
use rusqlite::{
	Connection,
	ffi::{
		SQLITE_DBSTATUS_CACHE_HIT, SQLITE_DBSTATUS_CACHE_MISS, SQLITE_DBSTATUS_CACHE_USED, SQLITE_OK,
		sqlite3_db_status, sqlite3_memory_used,
	},
};

use crate::pool::ReadPool;

pub fn global_memory_used() -> ByteSize {
	// SAFETY: takes no arguments and dereferences nothing; SQLite guards the counter internally.
	let used = unsafe { sqlite3_memory_used() };
	ByteSize::from_bytes(used.max(0) as u64)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ConnectionCacheSweep {
	pub used: ByteSize,
	pub hits: Count,
	pub misses: Count,
}

pub fn sweep_connection_cache(conn: &Connection) -> ConnectionCacheSweep {
	ConnectionCacheSweep {
		used: ByteSize::from_bytes(db_status(conn, SQLITE_DBSTATUS_CACHE_USED, false)),
		hits: Count::new(db_status(conn, SQLITE_DBSTATUS_CACHE_HIT, true)),
		misses: Count::new(db_status(conn, SQLITE_DBSTATUS_CACHE_MISS, true)),
	}
}

pub fn page_cache_metrics(
	conn: &Mutex<Option<Connection>>,
	readers: &ReadPool,
	hits: &AtomicU64,
	misses: &AtomicU64,
) -> PageCacheMetrics {
	let mut used = 0u64;
	let mut sampled = 0u64;
	let mut sweep = |conn: &Connection| {
		let swept = sweep_connection_cache(conn);
		hits.fetch_add(swept.hits.as_u64(), Ordering::Relaxed);
		misses.fetch_add(swept.misses.as_u64(), Ordering::Relaxed);
		used += swept.used.as_bytes();
		sampled += 1;
	};
	if let Some(guard) = conn.try_lock()
		&& let Some(conn) = guard.as_ref()
	{
		sweep(conn);
	}
	for slot in &readers.conns {
		if let Some(guard) = slot.try_lock()
			&& let Some(conn) = guard.as_ref()
		{
			sweep(conn);
		}
	}
	PageCacheMetrics {
		used: ByteSize::from_bytes(used),
		hits: Count::new(hits.load(Ordering::Relaxed)),
		misses: Count::new(misses.load(Ordering::Relaxed)),
		connections_sampled: Count::new(sampled),
		connections_total: Count::new(1 + readers.conns.len() as u64),
	}
}

fn db_status(conn: &Connection, op: c_int, reset: bool) -> u64 {
	let mut current: c_int = 0;
	let mut highwater: c_int = 0;
	// SAFETY: the handle is a live sqlite3* for the borrow of `conn`, and both out-params are owned locals.
	let rc = unsafe { sqlite3_db_status(conn.handle(), op, &mut current, &mut highwater, reset as c_int) };
	if rc == SQLITE_OK {
		current.max(0) as u64
	} else {
		0
	}
}

#[cfg(test)]
mod tests;

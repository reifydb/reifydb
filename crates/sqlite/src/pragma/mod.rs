// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use rusqlite::{Connection, ToSql};

use crate::{SqliteConfig, error::SqliteError};

pub fn apply(conn: &Connection, config: &SqliteConfig) -> Result<(), SqliteError> {
	if let Some(page_size) = config.page_size {
		set(conn, "page_size", page_size.as_bytes() as u32)?;
	}
	set(conn, "secure_delete", "FAST")?;
	set(conn, "journal_mode", "WAL")?;
	if let Some(synchronous_mode) = config.synchronous_mode {
		set(conn, "synchronous", synchronous_mode.as_str())?;
	}
	if let Some(temp_store) = config.temp_store {
		set(conn, "temp_store", temp_store.as_str())?;
	}
	if let Some(cache_size) = config.cache_size {
		set(conn, "cache_size", -(cache_size.as_kib() as i32))?;
	}
	if let Some(wal_autocheckpoint) = config.wal_autocheckpoint {
		set(conn, "wal_autocheckpoint", wal_autocheckpoint)?;
	}
	if let Some(mmap_size) = config.mmap_size {
		set(conn, "mmap_size", mmap_size.as_bytes() as i64)?;
	}
	conn.set_prepared_statement_cache_capacity(config.prepared_statement_cache_capacity as usize);
	Ok(())
}

pub fn apply_read_only(conn: &Connection, config: &SqliteConfig) -> Result<(), SqliteError> {
	set(conn, "query_only", true)?;
	if let Some(temp_store) = config.temp_store {
		set(conn, "temp_store", temp_store.as_str())?;
	}
	if let Some(cache_size) = config.cache_size {
		set(conn, "cache_size", -(cache_size.as_kib() as i32))?;
	}
	if let Some(mmap_size) = config.mmap_size {
		set(conn, "mmap_size", mmap_size.as_bytes() as i64)?;
	}
	conn.set_prepared_statement_cache_capacity(config.prepared_statement_cache_capacity as usize);
	Ok(())
}

pub fn shrink_memory(conn: &Connection) -> Result<(), SqliteError> {
	set(conn, "shrink_memory", 0)
}

pub fn shutdown(conn: &Connection) -> Result<(), SqliteError> {
	set(conn, "wal_checkpoint", "TRUNCATE")?;
	set(conn, "cache_size", 0)?;
	Ok(())
}

fn set<V: ToSql>(conn: &Connection, name: &str, value: V) -> Result<(), SqliteError> {
	conn.pragma_update(None, name, value).map_err(|source| SqliteError::Pragma {
		name: name.into(),
		source,
	})
}

#[cfg(test)]
mod tests;

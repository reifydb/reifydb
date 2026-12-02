// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod keyed;
pub(crate) mod range;

use reifydb_core::common::CommitVersion;
use reifydb_sqlite::batch::values_placeholders;

#[inline]
pub(crate) fn version_to_bytes(version: CommitVersion) -> [u8; 8] {
	version.0.to_be_bytes()
}

#[inline]
pub(crate) fn version_from_bytes(bytes: &[u8]) -> CommitVersion {
	CommitVersion(u64::from_be_bytes(bytes.try_into().expect("version must be 8 bytes")))
}

pub(crate) fn build_create_current_sql(table_name: &str) -> String {
	format!(
		"CREATE TABLE IF NOT EXISTS \"{0}\" (\
			key BLOB PRIMARY KEY,\
			version BLOB NOT NULL,\
			value BLOB,\
			updated_at INTEGER\
		) WITHOUT ROWID;\
		CREATE INDEX IF NOT EXISTS \"{0}__expiry\" ON \"{0}\" (updated_at) \
			WHERE value IS NOT NULL AND updated_at IS NOT NULL;",
		table_name
	)
}

pub(crate) fn build_expired_keys_sql(table_name: &str, has_cursor: bool, limit: usize) -> String {
	let mut sql = format!(
		"SELECT key, updated_at FROM \"{0}\" \
		 WHERE value IS NOT NULL AND updated_at IS NOT NULL AND updated_at < ?1",
		table_name
	);
	if has_cursor {
		sql.push_str(" AND (updated_at > ?2 OR (updated_at = ?2 AND key > ?3))");
	}
	sql.push_str(&format!(" ORDER BY updated_at, key LIMIT {}", limit));
	sql
}

pub(crate) fn build_current_keys_sql(table_name: &str, has_cursor: bool, limit: i64) -> String {
	if has_cursor {
		format!("SELECT key FROM \"{}\" WHERE key > ?1 ORDER BY key LIMIT {}", table_name, limit)
	} else {
		format!("SELECT key FROM \"{}\" ORDER BY key LIMIT {}", table_name, limit)
	}
}

pub(crate) fn build_current_exists_sql(table_name: &str) -> String {
	format!("SELECT EXISTS(SELECT 1 FROM \"{}\")", table_name)
}

pub(crate) fn build_max_version_sql(table_name: &str) -> String {
	format!("SELECT MAX(version) FROM \"{}\"", table_name)
}

pub(crate) fn build_get_current_sql(table_name: &str, key_count: usize) -> String {
	let placeholders = build_placeholders(key_count);
	format!("SELECT key, version, value FROM \"{}\" WHERE key IN ({})", table_name, placeholders)
}

fn build_placeholders(key_count: usize) -> String {
	let mut placeholders = String::with_capacity(key_count.saturating_mul(2));
	for i in 0..key_count {
		if i > 0 {
			placeholders.push(',');
		}
		placeholders.push('?');
	}
	placeholders
}

pub(crate) fn build_upsert_current_sql(table_name: &str) -> String {
	format!(
		"INSERT INTO \"{0}\" (key, version, value, updated_at) VALUES (?1, ?2, ?3, ?4) \
		 ON CONFLICT(key) DO UPDATE SET \
		     version = excluded.version, \
		     value = excluded.value, \
		     updated_at = excluded.updated_at \
		 WHERE excluded.version >= \"{0}\".version",
		table_name
	)
}

pub(crate) fn build_chunked_upsert_sql(table_name: &str, chunk: usize) -> String {
	format!(
		"INSERT INTO \"{0}\" (key, version, value, updated_at) VALUES {1} \
		 ON CONFLICT(key) DO UPDATE SET \
		     version = excluded.version, \
		     value = excluded.value, \
		     updated_at = excluded.updated_at \
		 WHERE excluded.version >= \"{0}\".version \
		 RETURNING key",
		table_name,
		values_placeholders(chunk, 4)
	)
}

pub(crate) fn build_delete_current_sql(table_name: &str, key_count: usize, returning: bool) -> String {
	let placeholders = build_placeholders(key_count);
	let suffix = if returning {
		" RETURNING key"
	} else {
		""
	};
	format!("DELETE FROM \"{}\" WHERE key IN ({}) AND version <= ?{}", table_name, placeholders, suffix)
}
pub(crate) fn build_create_current_sql_row(table_name: &str) -> String {
	format!(
		"CREATE TABLE IF NOT EXISTS \"{0}\" (\
			key INTEGER PRIMARY KEY,\
			version BLOB NOT NULL,\
			value BLOB,\
			updated_at INTEGER\
		);\
		CREATE INDEX IF NOT EXISTS \"{0}__expiry\" ON \"{0}\" (updated_at) \
			WHERE value IS NOT NULL AND updated_at IS NOT NULL;",
		table_name
	)
}

pub(crate) fn build_create_current_sql_partitioned(table_name: &str) -> String {
	format!(
		"CREATE TABLE IF NOT EXISTS \"{0}\" (\
			partition_hi INTEGER NOT NULL,\
			partition_lo INTEGER NOT NULL,\
			row INTEGER NOT NULL,\
			version BLOB NOT NULL,\
			value BLOB,\
			updated_at INTEGER,\
			PRIMARY KEY (partition_hi, partition_lo, row)\
		) WITHOUT ROWID;\
		CREATE INDEX IF NOT EXISTS \"{0}__expiry\" ON \"{0}\" (updated_at) \
			WHERE value IS NOT NULL AND updated_at IS NOT NULL;",
		table_name
	)
}

pub(crate) fn build_upsert_current_sql_row(table_name: &str) -> String {
	format!(
		"INSERT INTO \"{0}\" (key, version, value, updated_at) VALUES (?1, ?2, ?3, ?4) \
		 ON CONFLICT(key) DO UPDATE SET \
		     version = excluded.version, \
		     value = excluded.value, \
		     updated_at = excluded.updated_at \
		 WHERE excluded.version >= \"{0}\".version",
		table_name
	)
}

pub(crate) fn build_upsert_current_sql_partitioned(table_name: &str) -> String {
	format!(
		"INSERT INTO \"{0}\" (partition_hi, partition_lo, row, version, value, updated_at) \
		 VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
		 ON CONFLICT(partition_hi, partition_lo, row) DO UPDATE SET \
		     version = excluded.version, \
		     value = excluded.value, \
		     updated_at = excluded.updated_at \
		 WHERE excluded.version >= \"{0}\".version",
		table_name
	)
}

pub(crate) fn build_chunked_upsert_sql_row(table_name: &str, chunk: usize) -> String {
	format!(
		"INSERT INTO \"{0}\" (key, version, value, updated_at) VALUES {1} \
		 ON CONFLICT(key) DO UPDATE SET \
		     version = excluded.version, \
		     value = excluded.value, \
		     updated_at = excluded.updated_at \
		 WHERE excluded.version >= \"{0}\".version \
		 RETURNING key",
		table_name,
		values_placeholders(chunk, 4)
	)
}

pub(crate) fn build_chunked_upsert_sql_partitioned(table_name: &str, chunk: usize) -> String {
	format!(
		"INSERT INTO \"{0}\" (partition_hi, partition_lo, row, version, value, updated_at) VALUES {1} \
		 ON CONFLICT(partition_hi, partition_lo, row) DO UPDATE SET \
		     version = excluded.version, \
		     value = excluded.value, \
		     updated_at = excluded.updated_at \
		 WHERE excluded.version >= \"{0}\".version \
		 RETURNING partition_hi, partition_lo, row",
		table_name,
		values_placeholders(chunk, 6)
	)
}

pub(crate) fn build_delete_current_sql_row(table_name: &str, key_count: usize, returning: bool) -> String {
	let placeholders = build_placeholders(key_count);
	let suffix = if returning {
		" RETURNING key"
	} else {
		""
	};
	format!("DELETE FROM \"{}\" WHERE key IN ({}) AND version <= ?{}", table_name, placeholders, suffix)
}

fn build_triple_placeholders(key_count: usize) -> String {
	let mut out = String::new();
	for i in 0..key_count {
		if i > 0 {
			out.push_str(" OR ");
		}
		out.push_str("(partition_hi = ? AND partition_lo = ? AND row = ?)");
	}
	out
}

pub(crate) fn build_delete_current_sql_partitioned(table_name: &str, key_count: usize, returning: bool) -> String {
	let clause = build_triple_placeholders(key_count);
	let suffix = if returning {
		" RETURNING partition_hi, partition_lo, row"
	} else {
		""
	};
	format!("DELETE FROM \"{}\" WHERE ({}) AND version <= ?{}", table_name, clause, suffix)
}

pub(crate) fn build_current_keys_sql_row(table_name: &str, has_cursor: bool, limit: i64) -> String {
	if has_cursor {
		format!("SELECT key FROM \"{}\" WHERE key > ?1 ORDER BY key LIMIT {}", table_name, limit)
	} else {
		format!("SELECT key FROM \"{}\" ORDER BY key LIMIT {}", table_name, limit)
	}
}

pub(crate) fn build_current_keys_sql_partitioned(table_name: &str, has_cursor: bool, limit: i64) -> String {
	if has_cursor {
		format!(
			"SELECT partition_hi, partition_lo, row FROM \"{0}\" \
			 WHERE (partition_hi, partition_lo, row) > (?1, ?2, ?3) \
			 ORDER BY partition_hi, partition_lo, row LIMIT {1}",
			table_name, limit
		)
	} else {
		format!(
			"SELECT partition_hi, partition_lo, row FROM \"{0}\" \
			 ORDER BY partition_hi, partition_lo, row LIMIT {1}",
			table_name, limit
		)
	}
}

pub(crate) fn build_get_current_sql_row(table_name: &str, key_count: usize) -> String {
	let placeholders = build_placeholders(key_count);
	format!("SELECT key, version, value FROM \"{}\" WHERE key IN ({})", table_name, placeholders)
}

pub(crate) fn build_get_current_sql_partitioned(table_name: &str, key_count: usize) -> String {
	let clause = build_triple_placeholders(key_count);
	format!("SELECT partition_hi, partition_lo, row, version, value FROM \"{}\" WHERE {}", table_name, clause)
}

pub(crate) fn build_expired_keys_sql_row(table_name: &str, has_cursor: bool, limit: usize) -> String {
	let mut sql = format!(
		"SELECT key, updated_at FROM \"{0}\" \
		 WHERE value IS NOT NULL AND updated_at IS NOT NULL AND updated_at < ?1",
		table_name
	);
	if has_cursor {
		sql.push_str(" AND (updated_at > ?2 OR (updated_at = ?2 AND key > ?3))");
	}
	sql.push_str(&format!(" ORDER BY updated_at, key LIMIT {}", limit));
	sql
}

pub(crate) fn build_expired_keys_sql_partitioned(table_name: &str, has_cursor: bool, limit: usize) -> String {
	let mut sql = format!(
		"SELECT partition_hi, partition_lo, row, updated_at FROM \"{0}\" \
		 WHERE value IS NOT NULL AND updated_at IS NOT NULL AND updated_at < ?1",
		table_name
	);
	if has_cursor {
		sql.push_str(
			" AND (updated_at > ?2 OR (updated_at = ?2 AND (partition_hi, partition_lo, row) > (?3, ?4, ?5)))",
		);
	}
	sql.push_str(&format!(" ORDER BY updated_at, partition_hi, partition_lo, row LIMIT {}", limit));
	sql
}
pub(crate) fn build_create_current_sql_series(table_name: &str) -> String {
	format!(
		"CREATE TABLE IF NOT EXISTS \"{0}\" (\
			variant_tag INTEGER NOT NULL,\
			key INTEGER NOT NULL,\
			sequence INTEGER NOT NULL,\
			version BLOB NOT NULL,\
			value BLOB,\
			updated_at INTEGER,\
			PRIMARY KEY (variant_tag, key, sequence)\
		) WITHOUT ROWID;\
		CREATE INDEX IF NOT EXISTS \"{0}__expiry\" ON \"{0}\" (updated_at) \
			WHERE value IS NOT NULL AND updated_at IS NOT NULL;",
		table_name
	)
}

pub(crate) fn build_create_current_sql_partitioned_series(table_name: &str) -> String {
	format!(
		"CREATE TABLE IF NOT EXISTS \"{0}\" (\
			partition_hi INTEGER NOT NULL,\
			partition_lo INTEGER NOT NULL,\
			variant_tag INTEGER NOT NULL,\
			key INTEGER NOT NULL,\
			sequence INTEGER NOT NULL,\
			version BLOB NOT NULL,\
			value BLOB,\
			updated_at INTEGER,\
			PRIMARY KEY (partition_hi, partition_lo, variant_tag, key, sequence)\
		) WITHOUT ROWID;\
		CREATE INDEX IF NOT EXISTS \"{0}__expiry\" ON \"{0}\" (updated_at) \
			WHERE value IS NOT NULL AND updated_at IS NOT NULL;",
		table_name
	)
}

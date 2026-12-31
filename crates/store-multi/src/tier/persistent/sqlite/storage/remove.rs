// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound};

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_core::interface::store::EntryKind;
use reifydb_model::{error::diagnostic::internal::internal, lifecycle::progress::Progress};
use reifydb_value::{error, error::ValueError};
use rusqlite::{Transaction, TransactionBehavior, params_from_iter};
use tracing::instrument;

use crate::tier::persistent::sqlite::{
	entry::SqliteSchema,
	storage::{SqlitePersistentStorage, series_columns},
};

impl SqlitePersistentStorage {
	#[instrument(name = "store::multi::persistent::sqlite::remove_table", level = "debug", skip(self), fields(table = ?table, batch = batch))]
	pub fn remove_table(&self, table: EntryKind, batch: usize) -> Result<Progress, ValueError> {
		let guard = self.lock_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(shut_down());
		};
		let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
			.map_err(|e| error!(internal(format!("Failed to start persistent transaction: {}", e))))?;
		let table_sql = self.table_sql(&tx, table)?;
		let name = &table_sql.table_name;
		let columns = match table_sql.schema {
			SqliteSchema::Blob | SqliteSchema::Row => "key".to_string(),
			SqliteSchema::Partitioned => "partition, row".to_string(),
			schema @ (SqliteSchema::Series | SqliteSchema::PartitionedSeries) => {
				series_columns(schema).join(", ")
			}
		};
		let removed = tx
			.execute(
				&format!(
					r#"DELETE FROM "{name}" WHERE ({columns}) IN (SELECT {columns} FROM "{name}" LIMIT {batch})"#
				),
				[],
			)
			.map_err(|e| error!(internal(format!("Failed to remove rows of {}: {}", name, e))))?;
		if removed == batch {
			tx.commit().map_err(|e| {
				error!(internal(format!("Failed to commit persistent transaction: {}", e)))
			})?;
			return Ok(Progress::Yielded);
		}

		tx.execute_batch(&format!(r#"DROP TABLE "{name}""#))
			.map_err(|e| error!(internal(format!("Failed to drop persistent table {}: {}", name, e))))?;
		let mut samples = self.inner.samples.lock();
		let mut change = samples.change_of(&table);
		samples.remove_where(&table, &mut change, |_| true);
		let mut changes = HashMap::from([(table, change)]);
		let listed = samples.save(&tx, &mut changes)?;
		tx.commit().map_err(|e| error!(internal(format!("Failed to commit persistent transaction: {}", e))))?;
		samples.apply(changes, listed);
		samples.forget(&table);
		self.inner.table_sql.remove(&table);
		Ok(Progress::Exhausted)
	}

	#[instrument(name = "store::multi::persistent::sqlite::remove_range", level = "debug", skip(self, range), fields(table = ?table, batch = batch))]
	pub fn remove_range(
		&self,
		table: EntryKind,
		range: &EncodedKeyRange,
		batch: usize,
	) -> Result<Progress, ValueError> {
		let guard = self.lock_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(shut_down());
		};
		let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
			.map_err(|e| error!(internal(format!("Failed to start persistent transaction: {}", e))))?;
		let table_sql = self.table_sql(&tx, table)?;
		assert!(
			table_sql.schema == SqliteSchema::Blob,
			"a key range can only be removed from a table that stores whole keys, got {:?}",
			table
		);
		let name = &table_sql.table_name;

		let mut conditions: Vec<&str> = Vec::new();
		let mut params: Vec<&[u8]> = Vec::new();
		match &range.start {
			Bound::Included(key) => {
				conditions.push("key >= ?");
				params.push(key.as_slice());
			}
			Bound::Excluded(key) => {
				conditions.push("key > ?");
				params.push(key.as_slice());
			}
			Bound::Unbounded => {}
		}
		match &range.end {
			Bound::Included(key) => {
				conditions.push("key <= ?");
				params.push(key.as_slice());
			}
			Bound::Excluded(key) => {
				conditions.push("key < ?");
				params.push(key.as_slice());
			}
			Bound::Unbounded => {}
		}
		let filter = if conditions.is_empty() {
			String::new()
		} else {
			format!("WHERE {}", conditions.join(" AND "))
		};

		let removed: Vec<EncodedKey> = {
			let mut stmt = tx
				.prepare(&format!(
					r#"DELETE FROM "{name}" WHERE key IN (SELECT key FROM "{name}" {filter} LIMIT {batch}) RETURNING key"#
				))
				.map_err(|e| error!(internal(format!("Failed to prepare a range removal: {}", e))))?;
			let rows = stmt.query_map(params_from_iter(params), |row| row.get::<_, Vec<u8>>(0)).map_err(
				|e| error!(internal(format!("Failed to remove a range of {}: {}", name, e))),
			)?;
			rows.map(|key| key.map(EncodedKey::new))
				.collect::<Result<_, _>>()
				.map_err(|e| error!(internal(format!("Failed to read a removed key: {}", e))))?
		};

		let mut samples = self.inner.samples.lock();
		let mut change = samples.change_of(&table);
		for key in &removed {
			if let Some(hash) = change.pick(key.as_slice()) {
				change.record(hash, None);
			}
		}
		let mut changes = HashMap::from([(table, change)]);
		let listed = samples.save(&tx, &mut changes)?;
		tx.commit().map_err(|e| error!(internal(format!("Failed to commit persistent transaction: {}", e))))?;
		samples.apply(changes, listed);

		Ok(if removed.len() == batch {
			Progress::Yielded
		} else {
			Progress::Exhausted
		})
	}

	#[instrument(name = "store::multi::persistent::sqlite::remove_ranges", level = "debug", skip(self, ranges), fields(table = ?table, ranges = ranges.len()))]
	pub fn remove_ranges(
		&self,
		table: EntryKind,
		ranges: &[EncodedKeyRange],
	) -> Result<Vec<EncodedKey>, ValueError> {
		let guard = self.lock_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(shut_down());
		};
		let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
			.map_err(|e| error!(internal(format!("Failed to start persistent transaction: {}", e))))?;
		let table_sql = self.table_sql(&tx, table)?;
		assert!(
			table_sql.schema == SqliteSchema::Blob,
			"key ranges can only be removed from a table that stores whole keys, got {:?}",
			table
		);
		let mut samples = self.inner.samples.lock();
		let mut change = samples.change_of(&table);
		let mut removed = Vec::new();
		for range in ranges {
			removed.extend(delete_range(&tx, &table_sql.table_name, range)?);
		}
		for key in &removed {
			if let Some(hash) = change.pick(key.as_slice()) {
				change.record(hash, None);
			}
		}
		let mut changes = HashMap::from([(table, change)]);
		let listed = samples.save(&tx, &mut changes)?;
		tx.commit().map_err(|e| error!(internal(format!("Failed to commit persistent transaction: {}", e))))?;
		samples.apply(changes, listed);
		Ok(removed)
	}
}

fn delete_range(tx: &Transaction<'_>, name: &str, range: &EncodedKeyRange) -> Result<Vec<EncodedKey>, ValueError> {
	let bounds = [
		match &range.start {
			Bound::Included(key) => Some(("key >= ?", key)),
			Bound::Excluded(key) => Some(("key > ?", key)),
			Bound::Unbounded => None,
		},
		match &range.end {
			Bound::Included(key) => Some(("key <= ?", key)),
			Bound::Excluded(key) => Some(("key < ?", key)),
			Bound::Unbounded => None,
		},
	];
	let (conditions, params): (Vec<&str>, Vec<&[u8]>) =
		bounds.into_iter().flatten().map(|(condition, key)| (condition, key.as_slice())).unzip();
	let filter = if conditions.is_empty() {
		String::new()
	} else {
		format!("WHERE {}", conditions.join(" AND "))
	};
	let mut stmt = tx
		.prepare(&format!(r#"DELETE FROM "{name}" {filter} RETURNING key"#))
		.map_err(|e| error!(internal(format!("Failed to prepare a range removal: {}", e))))?;
	let keys = stmt
		.query_map(params_from_iter(params), |row| row.get::<_, Vec<u8>>(0))
		.map_err(|e| error!(internal(format!("Failed to remove a range of {}: {}", name, e))))?;
	keys.map(|key| key.map(EncodedKey::new))
		.collect::<Result<_, _>>()
		.map_err(|e| error!(internal(format!("Failed to read a removed key: {}", e))))
}

fn shut_down() -> ValueError {
	error!(internal("Persistent storage is shut down; refusing to report a removal that never ran".to_string()))
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::internal_error;
use reifydb_value::{error::ValueError, util::cowvec::CowVec};
use rusqlite::{Connection, Error as SqliteError, Transaction as SqliteTransaction, TransactionBehavior, params};

use crate::tier::persistent::sqlite::storage::{SqlitePersistentStorage, TABLE_NAME};

impl SqlitePersistentStorage {
	#[inline]
	pub(crate) fn begin_tx<'a>(&self, conn: &'a Connection) -> Result<SqliteTransaction<'a>, ValueError> {
		SqliteTransaction::new_unchecked(conn, TransactionBehavior::Immediate)
			.map_err(|e| internal_error!("Failed to start transaction: {}", e))
	}

	#[inline]
	pub(crate) fn insert_with_create_table_retry(
		&self,
		tx: &SqliteTransaction,
		entries: &[(EncodedKey, Option<CowVec<u8>>)],
	) -> Result<(), ValueError> {
		let result = insert_entries_in_tx(tx, TABLE_NAME, entries);
		if let Err(e) = result {
			if e.to_string().contains("no such table") {
				tx.execute(
					&format!(
						"CREATE TABLE IF NOT EXISTS \"{}\" (
							key BLOB NOT NULL PRIMARY KEY,
							value BLOB
						) WITHOUT ROWID",
						TABLE_NAME
					),
					[],
				)
				.map_err(|e| internal_error!("Failed to create table: {}", e))?;
				insert_entries_in_tx(tx, TABLE_NAME, entries)
					.map_err(|e| internal_error!("Failed to insert entries: {}", e))?;
			} else {
				return Err(internal_error!("Failed to insert entries: {}", e));
			}
		}
		Ok(())
	}

	#[inline]
	pub(crate) fn commit_tx(&self, tx: SqliteTransaction) -> Result<(), ValueError> {
		tx.commit().map_err(|e| internal_error!("Failed to commit transaction: {}", e))
	}
}

fn insert_entries_in_tx(
	tx: &SqliteTransaction,
	table_name: &str,
	entries: &[(EncodedKey, Option<CowVec<u8>>)],
) -> Result<(), SqliteError> {
	let mut upsert =
		tx.prepare_cached(&format!("INSERT OR REPLACE INTO \"{}\" (key, value) VALUES (?1, ?2)", table_name))?;
	let mut delete = tx.prepare_cached(&format!("DELETE FROM \"{}\" WHERE key = ?1", table_name))?;
	for (key, value) in entries {
		match value {
			Some(value) => upsert.execute(params![key.as_slice(), value.as_slice()])?,
			None => delete.execute(params![key.as_slice()])?,
		};
	}
	Ok(())
}

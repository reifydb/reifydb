// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{common::CommitVersion, error::diagnostic::internal::internal, interface::store::EntryKind};
use reifydb_store::sqlite::sample::{ByKeyHash, SampleChange};
use reifydb_store_commit::TierBatch;
use reifydb_value::{error, error::ValueError, util::cowvec::CowVec};
use rusqlite::{Connection, Error as SqliteError, ToSql, Transaction, TransactionBehavior, params_from_iter};
use tracing::{instrument, warn};

use crate::tier::persistent::sqlite::{
	query::version_to_bytes,
	storage::{
		SqlitePersistentStorage, TableSql, UPSERT_CHUNK,
		bounds::expiry_stamp,
		key_params::{push_key_params, read_returned_key},
		sample::MultiSample,
		source_storage, write_saved_through,
	},
};

struct Accepted<'a> {
	keys: &'a mut Vec<EncodedKey>,
	change: &'a mut SampleChange<MultiSample>,
}

impl Accepted<'_> {
	fn accept(&mut self, key: EncodedKey, size: impl FnOnce(u64) -> Option<u64>) {
		if let Some(hash) = self.change.pick(key.as_slice()) {
			self.change.record(hash, size(hash));
		}
		self.keys.push(key);
	}
}

impl SqlitePersistentStorage {
	fn upsert_entries_collecting_accepted(
		&self,
		tx: &Transaction,
		table: EntryKind,
		table_sql: &TableSql,
		version: CommitVersion,
		entries: &[(EncodedKey, Option<CowVec<u8>>)],
		writes: &mut Accepted<'_>,
	) -> Result<(), ValueError> {
		self.record_written_version(version);
		let new_version_bytes = version_to_bytes(version);
		let mut chunk_stmt = tx
			.prepare_cached(&table_sql.chunked_upsert_sql)
			.map_err(|e| error!(internal(format!("Failed to prepare chunked persistent upsert: {}", e))))?;
		let mut single_stmt = tx
			.prepare_cached(&table_sql.upsert_sql)
			.map_err(|e| error!(internal(format!("Failed to prepare persistent upsert: {}", e))))?;

		let mut sets: Vec<&(EncodedKey, Option<CowVec<u8>>)> = Vec::with_capacity(entries.len());
		let mut removals: Vec<&EncodedKey> = Vec::new();
		for entry in entries {
			if entry.1.is_some() {
				sets.push(entry);
			} else {
				removals.push(&entry.0);
			}
		}

		let storage = source_storage(table);
		let key_columns = table_sql.schema.key_column_count();

		let mut chunks = sets.chunks_exact(UPSERT_CHUNK);
		for chunk in chunks.by_ref() {
			self.inner.filter.add_many(chunk.iter().map(|(key, _)| (table, key)));
			let mut boxed: Vec<Box<dyn ToSql>> = Vec::with_capacity(chunk.len() * (key_columns + 3));
			let mut picked: ByKeyHash<u64> = ByKeyHash::default();
			for (key, value) in chunk.iter().copied() {
				if let Some(hash) = writes.change.pick(key.as_slice()) {
					picked.insert(hash, row_size(key, value.as_ref()));
				}
				push_key_params(table_sql.schema, key.as_slice(), &mut boxed)?;
				boxed.push(Box::new(new_version_bytes.to_vec()));
				boxed.push(Box::new(value.as_ref().map(|v| v.as_slice().to_vec())));
				boxed.push(Box::new(expiry_stamp(table, value.as_ref()).map(|at| at.to_nanos())));
			}
			let flat: Vec<&dyn ToSql> = boxed.iter().map(|p| p.as_ref()).collect();
			let returned = chunk_stmt
				.query_map(params_from_iter(flat), |row| read_returned_key(table_sql.schema, row))
				.map_err(|e| error!(internal(format!("Failed to upsert persistent rows: {}", e))))?;
			for key in returned {
				let key = key
					.map_err(|e| {
						error!(internal(format!(
							"Failed to read accepted persistent key: {}",
							e
						)))
					})?
					.into_encoded_key(storage);
				writes.accept(key, |hash| {
					Some(*picked.get(&hash).expect("an accepted key was part of its chunk"))
				});
			}
		}

		self.inner.filter.add_many(chunks.remainder().iter().map(|(key, _)| (table, key)));
		for (key, value) in chunks.remainder().iter().copied() {
			let mut boxed: Vec<Box<dyn ToSql>> = Vec::with_capacity(key_columns + 3);
			push_key_params(table_sql.schema, key.as_slice(), &mut boxed)?;
			boxed.push(Box::new(new_version_bytes.to_vec()));
			boxed.push(Box::new(value.as_ref().map(|v| v.as_slice().to_vec())));
			boxed.push(Box::new(expiry_stamp(table, value.as_ref()).map(|at| at.to_nanos())));
			let flat: Vec<&dyn ToSql> = boxed.iter().map(|p| p.as_ref()).collect();
			let affected = single_stmt
				.execute(params_from_iter(flat))
				.map_err(|e| error!(internal(format!("Failed to upsert persistent row: {}", e))))?;
			if affected > 0 {
				writes.accept(key.clone(), |_| Some(row_size(key, value.as_ref())));
			}
		}

		self.delete_entries_collecting_accepted(tx, table, table_sql, &new_version_bytes, &removals, writes)?;

		Ok(())
	}

	fn delete_entries_collecting_accepted(
		&self,
		tx: &Transaction,
		table: EntryKind,
		table_sql: &TableSql,
		version_bytes: &[u8],
		removals: &[&EncodedKey],
		writes: &mut Accepted<'_>,
	) -> Result<(), ValueError> {
		if removals.is_empty() {
			return Ok(());
		}
		let mut chunk_stmt = tx
			.prepare_cached(&table_sql.chunked_delete_sql)
			.map_err(|e| error!(internal(format!("Failed to prepare chunked persistent delete: {}", e))))?;
		let mut single_stmt = tx
			.prepare_cached(&table_sql.delete_sql)
			.map_err(|e| error!(internal(format!("Failed to prepare persistent delete: {}", e))))?;

		let storage = source_storage(table);
		let key_columns = table_sql.schema.key_column_count();

		let mut chunks = removals.chunks_exact(UPSERT_CHUNK);
		for chunk in chunks.by_ref() {
			let mut boxed: Vec<Box<dyn ToSql>> = Vec::with_capacity(chunk.len() * key_columns + 1);
			for key in chunk.iter() {
				push_key_params(table_sql.schema, key.as_slice(), &mut boxed)?;
			}
			boxed.push(Box::new(version_bytes.to_vec()));
			let flat: Vec<&dyn ToSql> = boxed.iter().map(|p| p.as_ref()).collect();
			let returned = chunk_stmt
				.query_map(params_from_iter(flat), |row| read_returned_key(table_sql.schema, row))
				.map_err(|e| error!(internal(format!("Failed to delete persistent rows: {}", e))))?;
			for key in returned {
				let key = key
					.map_err(|e| {
						error!(internal(format!(
							"Failed to read deleted persistent key: {}",
							e
						)))
					})?
					.into_encoded_key(storage);
				writes.accept(key, |_| None);
			}
		}

		for key in chunks.remainder().iter().copied() {
			let mut boxed: Vec<Box<dyn ToSql>> = Vec::with_capacity(key_columns + 1);
			push_key_params(table_sql.schema, key.as_slice(), &mut boxed)?;
			boxed.push(Box::new(version_bytes.to_vec()));
			let flat: Vec<&dyn ToSql> = boxed.iter().map(|p| p.as_ref()).collect();
			let affected = single_stmt
				.execute(params_from_iter(flat))
				.map_err(|e| error!(internal(format!("Failed to delete persistent row: {}", e))))?;
			if affected > 0 {
				writes.accept((*key).clone(), |_| None);
			}
		}

		Ok(())
	}

	#[instrument(name = "store::multi::persistent::sqlite::set", level = "debug", skip(self, batches), fields(table_count = batches.len(), version = version.0))]
	pub fn set_collecting_accepted(
		&self,
		version: CommitVersion,
		batches: TierBatch,
	) -> Result<Vec<EncodedKey>, ValueError> {
		let mut accepted = Vec::new();
		if batches.is_empty() {
			return Ok(accepted);
		}

		let guard = self.lock_conn();
		let Some(conn) = guard.as_ref() else {
			return Ok(accepted);
		};
		let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
			.map_err(|e| error!(internal(format!("Failed to start persistent transaction: {}", e))))?;

		let mut changes: HashMap<EntryKind, SampleChange<MultiSample>> = HashMap::new();
		for (table, entries) in batches {
			let table_sql = self.table_sql(&tx, table)?;
			Self::create_table_if_needed(&tx, &table_sql.create_sql)
				.map_err(|e| error!(internal(format!("Failed to ensure persistent table: {}", e))))?;

			self.upsert_entries_collecting_accepted(
				&tx,
				table,
				&table_sql,
				version,
				&entries,
				&mut Accepted {
					keys: &mut accepted,
					change: changes
						.entry(table)
						.or_insert_with(|| self.inner.samples.lock().change_of(&table)),
				},
			)?;
		}
		let listed = self.inner.samples.lock().save(&tx, &mut changes)?;

		tx.commit().map_err(|e| error!(internal(format!("Failed to commit persistent transaction: {}", e))))?;
		self.inner.samples.lock().apply(changes, listed);
		Ok(accepted)
	}

	#[instrument(name = "store::multi::persistent::sqlite::persist_sweep", level = "debug", skip(self, batches), fields(batch_count = batches.len()))]
	pub fn persist_sweep(
		&self,
		batches: Vec<(CommitVersion, TierBatch)>,
		saved_through: Option<CommitVersion>,
	) -> Result<Vec<EncodedKey>, ValueError> {
		let mut accepted = Vec::new();
		if saved_through.is_none() && batches.iter().all(|(_, batch)| batch.is_empty()) {
			return Ok(accepted);
		}

		let guard = self.lock_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(error!(internal(
				"Persistent storage is shut down; refusing to acknowledge a flush sweep whose \
				 writes would then be dropped from the commit buffer unpersisted"
					.to_string()
			)));
		};
		let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
			.map_err(|e| error!(internal(format!("Failed to start persistent transaction: {}", e))))?;

		let mut ensured: HashSet<EntryKind> = HashSet::new();
		let mut changes: HashMap<EntryKind, SampleChange<MultiSample>> = HashMap::new();
		for (version, batch) in batches {
			for (table, entries) in batch {
				let table_sql = self.table_sql(&tx, table)?;
				if ensured.insert(table) {
					Self::create_table_if_needed(&tx, &table_sql.create_sql).map_err(|e| {
						error!(internal(format!("Failed to ensure persistent table: {}", e)))
					})?;
				}

				self.upsert_entries_collecting_accepted(
					&tx,
					table,
					&table_sql,
					version,
					&entries,
					&mut Accepted {
						keys: &mut accepted,
						change: changes
							.entry(table)
							.or_insert_with(|| self.inner.samples.lock().change_of(&table)),
					},
				)?;
			}
		}
		let listed = self.inner.samples.lock().save(&tx, &mut changes)?;
		if let Some(version) = saved_through {
			write_saved_through(&tx, version)?;
		}

		tx.commit().map_err(|e| error!(internal(format!("Failed to commit persistent transaction: {}", e))))?;
		self.inner.samples.lock().apply(changes, listed);
		Ok(accepted)
	}

	pub(crate) fn create_table_if_needed(conn: &Connection, create_sql: &str) -> Result<(), SqliteError> {
		conn.execute_batch(create_sql)?;
		Ok(())
	}
}

fn row_size(key: &EncodedKey, value: Option<&CowVec<u8>>) -> u64 {
	(key.as_slice().len() + value.map_or(0, |value| value.len())) as u64
}

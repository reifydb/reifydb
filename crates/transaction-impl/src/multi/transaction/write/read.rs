// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	delta::{Delta, SetPre},
	key::any::TaggedKey,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_commit::VersionedGetResult;
use reifydb_transaction_api::{
	error::TransactionError,
	multi::types::{DeltaEntry, TransactionValue},
};
use reifydb_value::error::ValueError;
use tracing::{instrument, warn};

use crate::multi::transaction::write::{MultiWriteTransactionImpl, Phase};

impl MultiWriteTransactionImpl {
	#[instrument(name = "transaction::command::get_committed", level = "trace", skip(self, ctx, keys), fields(
		txn_id = %self.id,
		keys = keys.len()
	))]
	pub fn get_committed(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		if let Some(counters) = &self.counters {
			counters.get_committed_call(keys.iter().map(TaggedKey::kind));
		}
		let version = self.version();
		let encoded: Vec<EncodedKey> = keys.iter().map(TaggedKey::encode).collect();
		for key in keys {
			self.conflicts.mark_read(key);
		}
		let found = self.engine.store.get_versioned(ctx, &encoded, version)?;
		Ok(keys.iter()
			.zip(&encoded)
			.map(|(key, encoded)| match found.get(encoded) {
				Some(VersionedGetResult::Value {
					value,
					version,
				}) => Some(MultiVersionRow {
					key: key.clone(),
					bytes: EncodedBytes(value.clone()),
					version: *version,
				}
				.into()),
				_ => None,
			})
			.collect())
	}

	pub fn get_committed_or(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		shown: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		assert_eq!(keys.len(), shown.len(), "keys/shown length mismatch");
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		let mut rows = shown.to_vec();
		let (slots, own): (Vec<usize>, Vec<TaggedKey>) = keys
			.iter()
			.enumerate()
			.filter(|(_, key)| self.pending_writes.get(key).is_some())
			.map(|(slot, key)| (slot, key.clone()))
			.unzip();
		if own.is_empty() {
			return Ok(rows);
		}
		for (slot, committed) in slots.into_iter().zip(self.get_committed(ctx, &own)?) {
			if let Some(committed) = committed {
				rows[slot] = committed.bytes().clone();
			}
		}
		Ok(rows)
	}

	#[instrument(name = "transaction::command::get", level = "trace", skip(self, ctx, keys), fields(
		txn_id = %self.id,
		keys = keys.len()
	))]
	pub fn get(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		if keys.is_empty() {
			return Ok(Vec::new());
		}
		if let Some(counters) = &self.counters {
			counters.get_call(keys.iter().map(TaggedKey::kind));
		}
		self.read_many(ctx, keys, true)
	}

	#[instrument(name = "transaction::command::get_untracked", level = "trace", skip(self, ctx, keys), fields(
		txn_id = %self.id,
		keys = keys.len()
	))]
	pub fn get_untracked(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		if keys.is_empty() {
			return Ok(Vec::new());
		}
		if let Some(counters) = &self.counters {
			counters.get_call(keys.iter().map(TaggedKey::kind));
		}
		self.read_many(ctx, keys, false)
	}

	#[instrument(name = "transaction::command::contains", level = "trace", skip(self, ctx, keys), fields(
		txn_id = %self.id,
		keys = keys.len()
	))]
	pub fn contains(&mut self, ctx: &TransactionContext, keys: &[TaggedKey]) -> Result<Vec<bool>, ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		if keys.is_empty() {
			return Ok(Vec::new());
		}
		if let Some(counters) = &self.counters {
			counters.contains_call(keys.iter().map(TaggedKey::kind));
		}
		Ok(self.read_many(ctx, keys, true)?.iter().map(Option::is_some).collect())
	}

	fn read_many(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		tracked: bool,
	) -> Result<Vec<Option<TransactionValue>>, ValueError> {
		let version = self.version();
		let mut found: Vec<Option<TransactionValue>> = Vec::with_capacity(keys.len());
		let mut unread: Vec<usize> = Vec::new();
		for (slot, key) in keys.iter().enumerate() {
			match self.pending_writes.get(key) {
				Some(pending) => found.push(pending.bytes().map(|bytes| {
					DeltaEntry {
						delta: Delta::Set {
							key: pending.key().clone(),
							bytes: bytes.clone(),
							pre: SetPre::Unknown,
						},
						version: pending.version,
					}
					.into()
				})),
				None => {
					if tracked {
						self.conflicts.mark_read(key);
					}
					unread.push(slot);
					found.push(None);
				}
			}
		}
		if unread.is_empty() {
			return Ok(found);
		}
		let snapshot: Vec<TaggedKey> = unread.iter().map(|&slot| keys[slot].clone()).collect();
		for (slot, committed) in unread.into_iter().zip(self.engine.get(ctx, &snapshot, version)?) {
			found[slot] = committed.map(Into::into);
		}
		Ok(found)
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	vec,
};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_model::{
	delta::{Delta, RemoveAnnounce, SetPre},
	key::any::TaggedKey,
};
use reifydb_runtime::context::transaction::TransactionContext;
#[cfg(reifydb_assertions)]
use reifydb_value::util::hex::display as hex_display;
use reifydb_value::{byte_size::ByteSize, error::ValueError, reifydb_assertions};
use tracing::{instrument, warn};

use crate::{
	error::TransactionError,
	multi::{
		transaction::write::{MultiWriteTransaction, Phase, Rebase, Rewrite},
		types::DeltaEntry,
	},
};

impl MultiWriteTransaction {
	pub fn rewrite_on(&mut self, key: &TaggedKey, rewrite: Rewrite) {
		self.rewrites.entry(key.clone()).or_insert(rewrite);
	}

	pub fn set_rebased(&mut self, entries: Vec<(TaggedKey, EncodedBytes, Rebase)>) -> Result<(), ValueError> {
		let mut batched: BTreeMap<TaggedKey, EncodedBytes> = BTreeMap::new();
		let mut writes = Vec::with_capacity(entries.len());
		for (key, bytes, rebase) in entries {
			let pending = match batched.get(&key) {
				Some(earlier) => Some(Some(earlier.clone())),
				None => self.pending_writes.get(&key).map(|entry| entry.bytes().cloned()),
			};
			match (pending, self.rebases.get_mut(&key)) {
				(None, _) => {
					self.rebases.insert(key.clone(), (bytes.clone(), vec![rebase]));
				}
				(Some(Some(pending)), Some((written, steps))) if pending == *written => {
					*written = bytes.clone();
					steps.push(rebase);
				}
				_ => {
					self.rebases.remove(&key);
				}
			}
			batched.insert(key.clone(), bytes.clone());
			writes.push((key, bytes, SetPre::Unknown));
		}
		self.set_with_pre(writes)
	}

	#[instrument(name = "transaction::command::set", level = "trace", skip_all, fields(
		txn_id = %self.id,
		entries = entries.len()
	))]
	pub fn set(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		self.set_with_pre(entries.into_iter().map(|(key, bytes)| (key, bytes, SetPre::Unknown)))
	}

	#[instrument(name = "transaction::command::set_with_pre", level = "trace", skip_all, fields(
		txn_id = %self.id
	))]
	pub fn set_with_pre(
		&mut self,
		entries: impl IntoIterator<Item = (TaggedKey, EncodedBytes, SetPre), IntoIter: ExactSizeIterator>,
	) -> Result<(), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		let entries = entries.into_iter();
		if entries.len() == 0 {
			return Ok(());
		}
		let version = self.base_version();
		let pending: Vec<DeltaEntry> = entries
			.map(|(key, bytes, pre)| DeltaEntry {
				delta: Delta::Set {
					key,
					bytes,
					pre,
				},
				version,
			})
			.collect();
		if let Some(counters) = &self.counters {
			counters.set_call(pending.iter().map(|entry| entry.key().kind()));
		}
		reifydb_assertions! {
			for entry in &pending {
				assert!(
					!matches!(entry.key(), TaggedKey::OperatorState(_)),
					"operator state must reach the operator store through the committer split, never \
					 the multi store: {}",
					hex_display(entry.key().encode().as_ref())
				);
			}
		}
		let size = pending
			.iter()
			.fold(ByteSize::ZERO, |total, entry| total + self.pending_writes.estimate_size(entry));
		self.admit(pending.len() as u64, size)?;
		self.conflicts.reserve_writes(pending.len());
		self.delta_log.reserve(pending.len());
		for entry in pending {
			self.apply(entry);
		}
		Ok(())
	}

	#[instrument(name = "transaction::command::remove_with_pre", level = "trace", skip(self, entries), fields(
		txn_id = %self.id,
		keys = entries.len()
	))]
	pub fn remove_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		self.remove_deltas(entries.into_iter().map(|(key, pre)| Delta::remove_announced(key, pre)))
	}

	#[instrument(name = "transaction::command::remove", level = "trace", skip(self, ctx, entries), fields(
		txn_id = %self.id,
		keys = entries.len()
	))]
	pub fn remove(
		&mut self,
		ctx: &TransactionContext,
		entries: Vec<(TaggedKey, Option<EncodedBytes>)>,
	) -> Result<(), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		if entries.is_empty() {
			return Ok(());
		}
		if let Some(counters) = &self.counters {
			counters.remove_call(entries.iter().map(|(key, _)| key.kind()));
		}
		let version = self.base_version();
		let mut removed: BTreeSet<&TaggedKey> = BTreeSet::new();
		let first: Vec<bool> = entries.iter().map(|(key, _)| removed.insert(key)).collect();
		let unread: Vec<TaggedKey> = entries
			.iter()
			.zip(&first)
			.filter(|((_, pre), first)| **first && pre.is_none())
			.map(|((key, _), _)| key.clone())
			.collect();
		let mut read = self.get(ctx, &unread)?.into_iter();
		let mut pending: Vec<DeltaEntry> = Vec::with_capacity(entries.len());
		for ((key, pre), first) in entries.into_iter().zip(first) {
			let announce = match pre {
				Some(pre) => RemoveAnnounce::Announced {
					pre,
				},
				None if !first => RemoveAnnounce::Silent,
				None => match read.next().flatten() {
					Some(found) => RemoveAnnounce::Announced {
						pre: found.bytes().clone(),
					},
					None => RemoveAnnounce::Silent,
				},
			};
			pending.push(DeltaEntry {
				delta: Delta::Remove {
					key,
					announce,
				},
				version,
			});
		}
		reifydb_assertions! {
			for entry in &pending {
				assert!(
					!matches!(entry.key(), TaggedKey::OperatorState(_)),
					"operator state must reach the operator store through the committer split, never \
					 the multi store: {}",
					hex_display(entry.key().encode().as_ref())
				);
			}
		}
		let size = pending
			.iter()
			.fold(ByteSize::ZERO, |total, entry| total + self.pending_writes.estimate_size(entry));
		self.admit(pending.len() as u64, size)?;
		self.conflicts.reserve_writes(pending.len());
		self.delta_log.reserve(pending.len());
		for entry in pending {
			self.apply(entry);
		}
		Ok(())
	}

	#[instrument(name = "transaction::command::remove_unobserved", level = "trace", skip(self, ctx), fields(
		txn_id = %self.id,
		key = ?key
	))]
	fn remove_unobserved_any(&mut self, ctx: &TransactionContext, key: TaggedKey) -> Result<(), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		if let Some(counters) = &self.counters {
			counters.remove_key(key.kind());
		}
		let announce = match self.get(ctx, &[key.clone()])?.pop().flatten() {
			Some(found) => RemoveAnnounce::Unobserved {
				pre: found.bytes().clone(),
			},
			None => RemoveAnnounce::Silent,
		};
		self.modify(DeltaEntry {
			delta: Delta::Remove {
				key,
				announce,
			},
			version: self.base_version(),
		})
	}

	pub fn remove_unobserved<K: Into<TaggedKey> + Clone>(
		&mut self,
		ctx: &TransactionContext,
		key: &K,
	) -> Result<(), ValueError> {
		self.remove_unobserved_any(ctx, key.clone().into())
	}

	#[instrument(name = "transaction::command::remove_unobserved_with_pre", level = "trace", skip(self, entries), fields(
		txn_id = %self.id,
		keys = entries.len()
	))]
	pub fn remove_unobserved_with_pre(
		&mut self,
		entries: Vec<(TaggedKey, EncodedBytes)>,
	) -> Result<(), ValueError> {
		self.remove_deltas(entries.into_iter().map(|(key, pre)| Delta::remove_unobserved(key, pre)))
	}

	#[instrument(name = "transaction::command::remove_silent", level = "trace", skip(self, keys), fields(
		txn_id = %self.id,
		keys = keys.len()
	))]
	pub fn remove_silent(&mut self, keys: Vec<TaggedKey>) -> Result<(), ValueError> {
		self.remove_deltas(keys.into_iter().map(Delta::remove_silent))
	}

	fn remove_deltas(&mut self, deltas: impl ExactSizeIterator<Item = Delta>) -> Result<(), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}
		if deltas.len() == 0 {
			return Ok(());
		}
		let version = self.base_version();
		let pending: Vec<DeltaEntry> = deltas
			.map(|delta| DeltaEntry {
				delta,
				version,
			})
			.collect();
		if let Some(counters) = &self.counters {
			for entry in &pending {
				counters.remove_key(entry.key().kind());
			}
		}
		reifydb_assertions! {
			for entry in &pending {
				assert!(
					!matches!(entry.key(), TaggedKey::OperatorState(_)),
					"operator state must reach the operator store through the committer split, never \
					 the multi store: {}",
					hex_display(entry.key().encode().as_ref())
				);
			}
		}
		let size = pending
			.iter()
			.fold(ByteSize::ZERO, |total, entry| total + self.pending_writes.estimate_size(entry));
		self.admit(pending.len() as u64, size)?;
		self.conflicts.reserve_writes(pending.len());
		self.delta_log.reserve(pending.len());
		for entry in pending {
			self.apply(entry);
		}
		Ok(())
	}

	#[instrument(name = "transaction::multi::rollback", level = "debug", skip(self), fields(txn_id = %self.id))]
	pub fn rollback(&mut self) -> Result<(), ValueError> {
		if self.phase == Phase::Discarded {
			return Err(TransactionError::RolledBack.into());
		}

		self.pending_writes.rollback();
		self.conflicts.rollback();
		self.delta_log.clear();
		self.removed_after_set.clear();
		Ok(())
	}
}

impl MultiWriteTransaction {
	#[instrument(name = "transaction::command::modify", level = "trace", skip(self, pending), fields(
		txn_id = %self.id,
		is_remove = pending.was_removed()
	))]
	fn modify(&mut self, pending: DeltaEntry) -> Result<(), ValueError> {
		reifydb_assertions! {
			assert!(
				!matches!(pending.key(), TaggedKey::OperatorState(_)),
				"operator state must reach the operator store through the committer split, never the \
				 multi store: {}",
				hex_display(pending.key().encode().as_ref())
			);
		}

		let size = self.pending_writes.estimate_size(&pending);
		self.admit(1, size)?;
		self.apply(pending);
		Ok(())
	}

	fn admit(&mut self, entries: u64, size: ByteSize) -> Result<(), ValueError> {
		let cnt = self.count + entries;
		let size = self.size + size;
		if cnt >= self.pending_writes.batch_entries_max().entries()
			|| size >= self.pending_writes.batch_size_max()
		{
			return Err(TransactionError::TooLarge.into());
		}

		self.count = cnt;
		self.size = size;
		Ok(())
	}

	fn apply(&mut self, pending: DeltaEntry) {
		self.conflicts.mark_write(pending.key());

		self.delta_log.push(pending.clone());
		let removes = matches!(pending.delta, Delta::Remove { .. });
		let replaced = self.pending_writes.insert(pending);
		if removes
			&& let Some(DeltaEntry {
				delta: Delta::Set {
					key,
					..
				},
				..
			}) = replaced
		{
			self.removed_after_set.push(key);
		}
	}
}

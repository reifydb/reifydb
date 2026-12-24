// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem::take, ops::RangeBounds};

use indexmap::IndexMap;
use reifydb_core::{
	interface::store::{SingleVersionGet, SingleVersionRow},
	wal::SingleRecord,
};
use reifydb_model::{delta::SetPre, key::any::TaggedKey, return_internal_error};
use reifydb_runtime::sync::rwlock::{ArcRwLock, OwnedRwLockWriteGuard};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	util::{cowvec::CowVec, hex::encode},
};
use reifydb_wal::{lsn::Lsn, sync::WalMode};

use super::*;
use crate::{counting::Counters, error::TransactionError, wal::check_record_size};

pub struct KeyWriteLock {
	_guard: OwnedRwLockWriteGuard<()>,
}

impl KeyWriteLock {
	pub(crate) fn new(lock: ArcRwLock<()>) -> Self {
		Self {
			_guard: lock.write(),
		}
	}
}

pub struct SingleWriteTransaction<'a> {
	pub(crate) inner: &'a SingleTransactionInner,
	pub(crate) ctx: Arc<TransactionContext>,
	pub(crate) keys: Vec<EncodedKey>,
	ranges: Vec<EncodedKeyRange>,
	pub(crate) _key_locks: Vec<KeyWriteLock>,
	pending: IndexMap<EncodedKey, Delta>,
	fetched: HashMap<EncodedKey, Option<EncodedBytes>>,
	completed: bool,
	counters: Option<Counters>,
}

impl<'a> SingleWriteTransaction<'a> {
	pub(crate) fn new(
		inner: &'a SingleTransactionInner,
		ctx: Arc<TransactionContext>,
		keys: Vec<EncodedKey>,
		ranges: Vec<EncodedKeyRange>,
		key_locks: Vec<KeyWriteLock>,
		counters: Option<Counters>,
	) -> Self {
		Self {
			inner,
			ctx,
			keys,
			ranges,
			_key_locks: key_locks,
			pending: IndexMap::new(),
			fetched: HashMap::new(),
			completed: false,
			counters,
		}
	}

	#[inline]
	fn check_key_allowed(&self, key: &EncodedKey) -> Result<(), ValueError> {
		if self.keys.iter().any(|k| k == key) || self.ranges.iter().any(|range| range.contains(key)) {
			Ok(())
		} else {
			Err(TransactionError::KeyOutOfScope {
				key: encode(key),
			}
			.into())
		}
	}

	pub fn get<K: Into<TaggedKey> + Clone>(
		&mut self,
		keys: &[K],
	) -> Result<Vec<Option<SingleVersionRow>>, ValueError> {
		let mut encoded_keys = Vec::with_capacity(keys.len());
		let mut missing = Vec::new();
		let mut kinds = Vec::new();
		for key in keys {
			let key: TaggedKey = key.clone().into();
			let encoded = key.encode();
			self.check_key_allowed(&encoded)?;
			if !self.pending.contains_key(&encoded) && !self.fetched.contains_key(&encoded) {
				self.fetched.insert(encoded.clone(), None);
				missing.push(encoded.clone());
				if self.counters.is_some() {
					kinds.push(key.kind());
				}
			}
			encoded_keys.push(encoded);
		}

		if !missing.is_empty() {
			if let Some(counters) = &self.counters {
				counters.get_call(kinds);
			}
			let store = self.inner.store.read().clone();
			for (key, row) in missing.iter().zip(SingleVersionGet::get(&store, &self.ctx, &missing)?) {
				self.fetched.insert(key.clone(), row.map(|row| row.bytes));
			}
		}

		Ok(encoded_keys.into_iter().map(|encoded| self.lookup(encoded)).collect())
	}

	fn lookup(&self, encoded: EncodedKey) -> Option<SingleVersionRow> {
		if let Some(delta) = self.pending.get(&encoded) {
			return match delta {
				Delta::Set {
					bytes,
					..
				} => Some(SingleVersionRow {
					key: encoded,
					bytes: bytes.clone(),
				}),
				Delta::Remove {
					..
				} => None,
			};
		}
		self.fetched.get(&encoded).cloned().flatten().map(|bytes| SingleVersionRow {
			key: encoded,
			bytes,
		})
	}

	pub fn set<K: Into<TaggedKey> + Clone, B: Into<EncodedBytes>>(
		&mut self,
		entries: Vec<(K, B)>,
	) -> Result<(), ValueError> {
		let entries = self.scoped(entries)?;
		for (key, encoded, bytes) in entries {
			let delta = Delta::Set {
				key,
				bytes: bytes.into(),
				pre: SetPre::Unknown,
			};
			self.pending.insert(encoded, delta);
		}
		Ok(())
	}

	pub fn remove<K: Into<TaggedKey> + Clone>(&mut self, keys: &[K]) -> Result<(), ValueError> {
		let entries = self.scoped(keys.iter().map(|key| (key.clone(), ())).collect())?;
		for (key, encoded, ()) in entries {
			self.pending.insert(encoded, Delta::remove_silent(key));
		}
		Ok(())
	}

	fn scoped<K: Into<TaggedKey>, V>(
		&self,
		entries: Vec<(K, V)>,
	) -> Result<Vec<(TaggedKey, EncodedKey, V)>, ValueError> {
		let mut scoped = Vec::with_capacity(entries.len());
		for (key, value) in entries {
			let key: TaggedKey = key.into();
			let encoded = key.encode();
			self.check_key_allowed(&encoded)?;
			scoped.push((key, encoded, value));
		}
		Ok(scoped)
	}

	pub fn commit(&mut self) -> Result<(), ValueError> {
		let deltas = self.drain_pending();

		if !deltas.is_empty() {
			self.commit_deltas(deltas)?;
		}

		self.completed = true;
		Ok(())
	}

	pub fn commit_durable(&mut self) -> Result<(), ValueError> {
		let deltas = self.drain_pending();
		if deltas.is_empty() {
			self.completed = true;
			return Ok(());
		}
		let lsn = self.commit_deltas(deltas)?;
		self.completed = true;
		match self.inner.wal.mode() {
			WalMode::Sync => {}
			WalMode::Async {
				..
			}
			| WalMode::CheckpointSync => {
				if self.inner.wal.durable() < Some(lsn) {
					self.inner.wal.sync().unwrap_or_else(|err| {
						panic!(
							"durable single commit at lsn {} failed to flush the commit log: {err}",
							lsn.as_u64()
						)
					});
				}
			}
			WalMode::Off => {
				let store = self.inner.store.read().clone();
				if !store.flush_pending_blocking() {
					return_internal_error!(
						"durable single commit at lsn {} did not reach the single store",
						lsn.as_u64()
					);
				}
			}
		}
		Ok(())
	}

	#[inline]
	fn drain_pending(&mut self) -> Vec<Delta> {
		take(&mut self.pending).into_iter().map(|(_, delta)| delta).collect()
	}

	#[inline]
	fn commit_deltas(&self, deltas: Vec<Delta>) -> Result<Lsn, ValueError> {
		reifydb_assertions! {
			let count = deltas.len();
			assert!(
				count > 0,
				"commit_deltas must not run on an empty delta set; an empty store commit \
				 acquires the store write lock for a no-op transaction (count={count})"
			);
		}

		let mut encoded = Vec::new();
		SingleRecord::encode_deltas(&deltas, &mut encoded);
		check_record_size(&self.inner.wal, &encoded)?;
		let lsn = {
			let store = self.inner.store.write();
			let _in_flight = store.begin_commit();
			let lsn = self
				.inner
				.wal
				.append_encoded(self.inner.clock.now(), SingleRecord::KIND, encoded)
				.unwrap_or_else(|err| {
					panic!(
						"single commit of {} deltas failed to append to the commit log: {err}",
						deltas.len()
					)
				});
			if let Err(err) = store.commit_logged(CowVec::new(deltas), lsn) {
				panic!("single commit is in the commit log but failed to install in the store: {err}");
			}
			lsn
		};
		if self.inner.wal.mode() == WalMode::Sync && self.inner.wal.durable() < Some(lsn) {
			self.inner.wal.sync().unwrap_or_else(|err| {
				panic!("single commit at lsn {} failed to flush the commit log: {err}", lsn.as_u64())
			});
		}
		Ok(lsn)
	}

	pub fn rollback(&mut self) -> Result<(), ValueError> {
		self.pending.clear();
		self.completed = true;
		Ok(())
	}
}

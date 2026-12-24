// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, mem::size_of, ops::Bound, sync::Arc};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::metrics::heap::HeapSize;
use reifydb_runtime::{context::transaction::TransactionContext, sync::rwlock::RwLock};
use reifydb_value::{error::ValueError, util::cowvec::CowVec};
use tracing::instrument;

use crate::tier::{RangeBatch, RangeCursor, RawEntry, TierBackend, TierStorage};

const ENTRY_OVERHEAD: usize = size_of::<EncodedKey>() + size_of::<Option<CowVec<u8>>>();

type MemoryStore = Arc<RwLock<Rows>>;

#[derive(Default)]
struct Rows {
	map: BTreeMap<EncodedKey, Option<CowVec<u8>>>,
	bytes: usize,
}

impl Rows {
	fn insert(&mut self, key: EncodedKey, value: Option<CowVec<u8>>) {
		let key_bytes = key.heap_size();
		self.bytes += key_bytes + value_bytes(&value);
		if let Some(replaced) = self.map.insert(key, value) {
			self.bytes -= key_bytes + value_bytes(&replaced);
		}
	}

	fn remove(&mut self, key: &EncodedKey) {
		if let Some((key, value)) = self.map.remove_entry(key) {
			self.bytes -= key.heap_size() + value_bytes(&value);
		}
	}

	fn clear(&mut self) {
		self.map.clear();
		self.bytes = 0;
	}
}

fn value_bytes(value: &Option<CowVec<u8>>) -> usize {
	value.as_ref().map_or(0, CowVec::len)
}

#[derive(Clone)]
pub struct MemoryRowStorage {
	inner: Arc<MemoryRowStorageInner>,
}

struct MemoryRowStorageInner {
	data: MemoryStore,
}

impl Default for MemoryRowStorage {
	fn default() -> Self {
		Self::new()
	}
}

impl MemoryRowStorage {
	#[instrument(name = "store::single::memory::new", level = "debug")]
	pub fn new() -> Self {
		Self {
			inner: Arc::new(MemoryRowStorageInner {
				data: Arc::new(RwLock::new(Rows::default())),
			}),
		}
	}

	pub fn memory_usage(&self) -> (usize, usize) {
		let rows = self.inner.data.read();
		(rows.map.len(), rows.map.len() * ENTRY_OVERHEAD + rows.bytes)
	}

	pub fn set_without_tombstones(&self, entries: Vec<(EncodedKey, Option<CowVec<u8>>)>) -> Result<(), ValueError> {
		let mut rows = self.inner.data.write();
		for (key, value) in entries {
			match value {
				Some(value) => {
					rows.insert(key, Some(value));
				}
				None => {
					rows.remove(&key);
				}
			}
		}
		Ok(())
	}

	pub fn remove_flushed(&self, keys: &[&EncodedKey]) {
		let mut rows = self.inner.data.write();
		for key in keys {
			rows.remove(key);
		}
	}
}

impl TierStorage for MemoryRowStorage {
	#[instrument(name = "store::single::memory::get", level = "trace", skip(self, _ctx, keys), fields(keys = keys.len()))]
	fn get(&self, _ctx: &TransactionContext, keys: &[&[u8]]) -> Result<Vec<Option<CowVec<u8>>>, ValueError> {
		let rows = self.inner.data.read();
		Ok(keys.iter().map(|key| rows.map.get(*key).cloned().flatten()).collect())
	}

	#[instrument(name = "store::single::memory::get_with_tombstone", level = "trace", skip(self, _ctx, keys), fields(keys = keys.len()))]
	fn get_with_tombstone(
		&self,
		_ctx: &TransactionContext,
		keys: &[&[u8]],
	) -> Result<Vec<Option<Option<CowVec<u8>>>>, ValueError> {
		let rows = self.inner.data.read();
		Ok(keys.iter().map(|key| rows.map.get(*key).cloned()).collect())
	}

	#[instrument(name = "store::single::memory::set", level = "trace", skip(self, entries), fields(entry_count = entries.len()))]
	fn set(&self, entries: Vec<(EncodedKey, Option<CowVec<u8>>)>) -> Result<(), ValueError> {
		let mut rows = self.inner.data.write();
		for (key, value) in entries {
			rows.insert(key, value);
		}
		Ok(())
	}

	#[instrument(name = "store::single::memory::range_next", level = "trace", skip(self, _ctx, cursor))]
	fn range_next(
		&self,
		_ctx: &TransactionContext,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		if cursor.is_exhausted() {
			return Ok(RangeBatch::empty());
		}

		let rows = self.inner.data.read();

		let actual_start = if let Some(last_key) = cursor.last_key() {
			Bound::Excluded(last_key.as_slice())
		} else {
			start
		};

		let entries: Vec<RawEntry> =
			rows.map.range::<[u8], _>((actual_start, end))
				.take(batch_size)
				.map(|(k, v)| RawEntry {
					key: k.clone(),
					value: v.clone(),
				})
				.collect();

		if let Some(last_entry) = entries.last() {
			cursor.advance(last_entry.key.clone());
			if entries.len() < batch_size {
				cursor.finish();
			}
		} else {
			cursor.finish();
		}

		Ok(RangeBatch {
			entries,
			has_more: !cursor.is_exhausted(),
		})
	}

	#[instrument(name = "store::single::memory::range_rev_next", level = "trace", skip(self, _ctx, cursor))]
	fn range_rev_next(
		&self,
		_ctx: &TransactionContext,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		if cursor.is_exhausted() {
			return Ok(RangeBatch::empty());
		}

		let rows = self.inner.data.read();

		let actual_end = if let Some(last_key) = cursor.last_key() {
			Bound::Excluded(last_key.as_slice())
		} else {
			end
		};

		let entries: Vec<RawEntry> =
			rows.map.range::<[u8], _>((start, actual_end))
				.rev()
				.take(batch_size)
				.map(|(k, v)| RawEntry {
					key: k.clone(),
					value: v.clone(),
				})
				.collect();

		if let Some(last_entry) = entries.last() {
			cursor.advance(last_entry.key.clone());
			if entries.len() < batch_size {
				cursor.finish();
			}
		} else {
			cursor.finish();
		}

		Ok(RangeBatch {
			entries,
			has_more: !cursor.is_exhausted(),
		})
	}

	#[instrument(name = "store::single::memory::ensure_table", level = "debug", skip(self))]
	fn ensure_table(&self) -> Result<(), ValueError> {
		Ok(())
	}

	#[instrument(name = "store::single::memory::clear_table", level = "debug", skip(self))]
	fn clear_table(&self) -> Result<(), ValueError> {
		let mut rows = self.inner.data.write();
		rows.clear();
		Ok(())
	}
}

impl TierBackend for MemoryRowStorage {}

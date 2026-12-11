// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod storage;

use crossbeam_skiplist::SkipMap;
use reifydb_core::{error::CoreError, interface::catalog::storage::StorageId};
use reifydb_runtime::sync::{Arc, mutex::Mutex};
use reifydb_value::{error::ValueError, value::value_type::ValueType};

pub const ROW_BLOCK: u64 = 100_000;

pub trait RowSequenceStorage {
	fn load(&mut self, storage: StorageId) -> Result<Option<u64>, ValueError>;

	fn persist_durable(&mut self, storage: StorageId, value: u64) -> Result<(), ValueError>;

	fn persist(&mut self, storage: StorageId, value: u64) -> Result<(), ValueError>;

	fn remove(&mut self, storage: StorageId) -> Result<(), ValueError>;
}

#[derive(Debug, Default)]
pub struct RowSequenceBlocks {
	blocks: SkipMap<StorageId, Arc<Mutex<Block>>>,
}

#[derive(Debug, Default)]
struct Block {
	loaded: bool,
	next: u64,
	end: u64,
}

impl RowSequenceBlocks {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn reserve<S: RowSequenceStorage>(
		&self,
		store: &mut S,
		storage: StorageId,
		count: u64,
	) -> Result<u64, ValueError> {
		let block = self.blocks.get_or_insert_with(storage, || Arc::new(Mutex::new(Block::default())));
		let block = block.value().clone();
		let mut block = block.lock();
		if !block.loaded {
			let persisted = store.load(storage)?.unwrap_or(0);
			block.next = persisted;
			block.end = persisted;
			block.loaded = true;
		}
		let Some(first) = block.next.checked_add(1) else {
			return Err(exhausted());
		};
		if count == 0 {
			return Ok(first);
		}
		let Some(last) = block.next.checked_add(count) else {
			return Err(exhausted());
		};
		if last > block.end {
			let end = last.saturating_add(ROW_BLOCK);
			store.persist_durable(storage, end)?;
			block.end = end;
		}
		block.next = last;
		Ok(first)
	}

	pub fn write_back<S: RowSequenceStorage>(&self, store: &mut S) -> Result<(), ValueError> {
		for entry in self.blocks.iter() {
			let block = entry.value().clone();
			let mut block = block.lock();
			if block.loaded && block.end != block.next {
				store.persist(*entry.key(), block.next)?;
				block.end = block.next;
			}
		}
		Ok(())
	}

	pub fn forget<S: RowSequenceStorage>(
		&self,
		store: Option<&mut S>,
		storage: StorageId,
	) -> Result<(), ValueError> {
		let Some(entry) = self.blocks.get(&storage) else {
			if let Some(store) = store {
				store.remove(storage)?;
			}
			return Ok(());
		};
		let block = entry.value().clone();
		let _block = block.lock();
		if let Some(store) = store {
			store.remove(storage)?;
		}
		entry.remove();
		Ok(())
	}

	pub fn snapshot(&self) -> Vec<(StorageId, Option<(u64, u64)>)> {
		self.blocks
			.iter()
			.map(|entry| {
				let block = entry.value().lock();
				let state = block.loaded.then_some((block.next, block.end));
				(*entry.key(), state)
			})
			.collect()
	}
}

fn exhausted() -> ValueError {
	CoreError::SequenceExhausted {
		value_type: ValueType::Uint64,
	}
	.into()
}

#[cfg(test)]
mod tests;

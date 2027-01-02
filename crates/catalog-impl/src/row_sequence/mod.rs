// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod storage;

use crossbeam_skiplist::SkipMap;
use reifydb_model::{error::CoreError, interface::catalog::storage::StorageId};
#[cfg(not(any(target_arch = "wasm32", reifydb_dst)))]
use reifydb_runtime::sync::thread::Builder;
use reifydb_runtime::sync::{
	Arc,
	condvar::Condvar,
	mutex::{Mutex, MutexGuard},
};
#[cfg(not(any(target_arch = "wasm32", reifydb_dst)))]
use reifydb_transaction_api::error::TransactionError;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

pub const ROW_BLOCK: u64 = 100_000;

pub trait RowSequenceStorage {
	fn load(&mut self, storage: StorageId) -> Result<Option<u64>, ValueError>;

	fn persist_durable(&mut self, storage: StorageId, value: u64) -> Result<(), ValueError>;

	fn persist(&mut self, storage: StorageId, value: u64) -> Result<(), ValueError>;

	fn remove(&mut self, storage: StorageId) -> Result<(), ValueError>;

	fn refiller(&mut self) -> Option<Refill> {
		None
	}
}

pub type Refill = Box<dyn FnOnce(StorageId, u64) -> Result<(), ValueError> + Send>;

#[derive(Debug, Default)]
pub struct RowSequenceBlocks {
	blocks: SkipMap<StorageId, Arc<Slot>>,
	#[cfg_attr(any(target_arch = "wasm32", reifydb_dst), allow(dead_code))]
	refills_on_demand: bool,
}

#[derive(Debug, Default)]
struct Slot {
	block: Mutex<Block>,
	refilled: Condvar,
}

impl Slot {
	fn lock_settled(&self) -> MutexGuard<'_, Block> {
		let mut block = self.block.lock();
		while block.refilling {
			self.refilled.wait(&mut block);
		}
		block
	}
}

#[derive(Debug, Default)]
struct Block {
	loaded: bool,
	next: u64,
	end: u64,
	refilling: bool,
}

impl RowSequenceBlocks {
	pub fn without_threads() -> Self {
		Self {
			refills_on_demand: true,
			..Self::default()
		}
	}

	pub fn new() -> Self {
		Self::default()
	}

	pub fn reserve<S: RowSequenceStorage>(
		&self,
		store: &mut S,
		storage: StorageId,
		count: u64,
	) -> Result<u64, ValueError> {
		let slot = self.blocks.get_or_insert_with(storage, || Arc::new(Slot::default()));
		let slot = slot.value().clone();
		let mut block = slot.block.lock();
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
		while block.refilling && block.next.checked_add(count).is_none_or(|last| last > block.end) {
			slot.refilled.wait(&mut block);
		}
		let Some(first) = block.next.checked_add(1) else {
			return Err(exhausted());
		};
		let Some(last) = block.next.checked_add(count) else {
			return Err(exhausted());
		};
		if last > block.end {
			let end = last.saturating_add(ROW_BLOCK);
			store.persist_durable(storage, end)?;
			block.end = end;
		}
		block.next = last;
		#[cfg(not(any(target_arch = "wasm32", reifydb_dst)))]
		if !self.refills_on_demand {
			refill_ahead(store, storage, &slot, &mut block);
		}
		Ok(first)
	}

	pub fn write_back<S: RowSequenceStorage>(&self, store: &mut S) -> Result<(), ValueError> {
		for entry in self.blocks.iter() {
			let slot = entry.value().clone();
			let mut block = slot.lock_settled();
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
		let slot = entry.value().clone();
		let _block = slot.lock_settled();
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
				let block = entry.value().block.lock();
				let state = block.loaded.then_some((block.next, block.end));
				(*entry.key(), state)
			})
			.collect()
	}
}

#[cfg(not(any(target_arch = "wasm32", reifydb_dst)))]
fn refill_ahead<S: RowSequenceStorage>(store: &mut S, storage: StorageId, slot: &Arc<Slot>, block: &mut Block) {
	if block.refilling || block.end - block.next >= ROW_BLOCK / 2 {
		return;
	}
	let Some(refill) = store.refiller() else {
		return;
	};
	let target = block.end.saturating_add(ROW_BLOCK);
	if target == block.end {
		return;
	}
	block.refilling = true;
	let slot = slot.clone();
	Builder::new()
		.name("row-sequence-refill".to_string())
		.spawn(move || {
			let refilled = match refill(storage, target) {
				Ok(()) => true,
				Err(e) if TransactionError::is_shutting_down(&e) => false,
				Err(e) => panic!(
					"row sequence refill of {storage:?} to {target} could not be persisted: {e}"
				),
			};
			let mut block = slot.block.lock();
			if refilled {
				block.end = block.end.max(target);
			}
			block.refilling = false;
			slot.refilled.notify_all();
		})
		.expect("the row sequence could not start the thread that refills its block");
}

fn exhausted() -> ValueError {
	CoreError::SequenceExhausted {
		value_type: ValueType::Uint64,
	}
	.into()
}

#[cfg(test)]
mod tests;

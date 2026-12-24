// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::HashMap};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_model::key::operator::state::GroupStateKey;

pub type StateIteratorHandle = u64;
type StateIteratorBatch = (*const (Vec<u8>, Vec<u8>), usize);

thread_local! {
	static ITERATOR_REGISTRY: RefCell<IteratorRegistry> = RefCell::new(IteratorRegistry::new());
}

struct BatchIterator {
	items: Vec<(Vec<u8>, Vec<u8>)>,
	index: usize,
}

impl BatchIterator {
	fn new(items: Vec<(Vec<u8>, Vec<u8>)>) -> Self {
		Self {
			items,
			index: 0,
		}
	}
}

struct IteratorRegistry {
	next_handle: StateIteratorHandle,
	iterators: HashMap<StateIteratorHandle, BatchIterator>,
}

impl IteratorRegistry {
	fn new() -> Self {
		Self {
			next_handle: 1,
			iterators: HashMap::new(),
		}
	}

	fn insert(&mut self, iter: BatchIterator) -> StateIteratorHandle {
		let handle = self.next_handle;
		self.next_handle = self.next_handle.wrapping_add(1);
		self.iterators.insert(handle, iter);
		handle
	}

	fn get_mut(&mut self, handle: StateIteratorHandle) -> Option<&mut BatchIterator> {
		self.iterators.get_mut(&handle)
	}

	fn remove(&mut self, handle: StateIteratorHandle) -> Option<BatchIterator> {
		self.iterators.remove(&handle)
	}
}

pub(crate) fn create_iterator(entries: Vec<(GroupStateKey, EncodedBytes)>) -> StateIteratorHandle {
	create_entry_iterator(
		entries.into_iter().map(|(key, bytes)| (key.as_slice().to_vec(), bytes.to_vec())).collect(),
	)
}

pub(crate) fn create_entry_iterator(items: Vec<(Vec<u8>, Vec<u8>)>) -> StateIteratorHandle {
	let iter = BatchIterator::new(items);
	ITERATOR_REGISTRY.with(|r| r.borrow_mut().insert(iter))
}

pub(crate) fn next_iterator_batch(handle: StateIteratorHandle, cap: usize) -> Option<StateIteratorBatch> {
	ITERATOR_REGISTRY.with(|r| {
		let mut registry = r.borrow_mut();
		let iter = registry.get_mut(handle)?;
		let remaining = iter.items.len().saturating_sub(iter.index);
		let take = remaining.min(cap);
		let start = iter.items[iter.index..].as_ptr();
		iter.index += take;
		Some((start, take))
	})
}

pub(crate) fn free_iterator(handle: StateIteratorHandle) -> bool {
	ITERATOR_REGISTRY.with(|r| r.borrow_mut().remove(handle).is_some())
}

#[cfg(test)]
pub mod tests;

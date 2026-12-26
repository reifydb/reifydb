// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicU64, Ordering};

use reifydb_value::byte_size::ByteSize;

#[derive(Debug)]
pub struct MemoryBudget {
	used: AtomicU64,
	limit: AtomicU64,
}

impl MemoryBudget {
	pub fn new(limit: ByteSize) -> Self {
		Self {
			used: AtomicU64::new(0),
			limit: AtomicU64::new(limit.as_bytes()),
		}
	}

	pub fn charge(&self, bytes: ByteSize) {
		self.used.fetch_add(bytes.as_bytes(), Ordering::Relaxed);
	}

	pub fn try_charge(&self, bytes: ByteSize) -> bool {
		let amount = bytes.as_bytes();
		let limit = self.limit.load(Ordering::Relaxed);
		let mut current = self.used.load(Ordering::Relaxed);
		loop {
			let next = current.saturating_add(amount);
			if next > limit {
				return false;
			}
			match self.used.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
				Ok(_) => return true,
				Err(observed) => current = observed,
			}
		}
	}

	pub fn release(&self, bytes: ByteSize) {
		let amount = bytes.as_bytes();
		let mut current = self.used.load(Ordering::Relaxed);
		loop {
			let next = current.saturating_sub(amount);
			match self.used.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
				Ok(_) => return,
				Err(observed) => current = observed,
			}
		}
	}

	pub fn over_budget(&self) -> bool {
		self.used.load(Ordering::Relaxed) > self.limit.load(Ordering::Relaxed)
	}

	pub fn used(&self) -> ByteSize {
		ByteSize::from_bytes(self.used.load(Ordering::Relaxed))
	}

	pub fn limit(&self) -> ByteSize {
		ByteSize::from_bytes(self.limit.load(Ordering::Relaxed))
	}

	pub fn reset(&self) {
		self.used.store(0, Ordering::Relaxed);
	}
}

#[cfg(test)]
mod tests;

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::{error::diagnostic::query::memory_limit_exceeded, util::budget::MemoryBudget};
use reifydb_value::{byte_size::ByteSize, error, error::ValueError};

#[derive(Debug, Clone, Default)]
pub struct HeldMemory(Option<Arc<MemoryBudget>>);

impl HeldMemory {
	pub fn limited(limit: ByteSize) -> Self {
		Self(Some(Arc::new(MemoryBudget::new(limit))))
	}

	pub fn check(&self) -> Result<(), ValueError> {
		match &self.0 {
			Some(budget) if budget.over_budget() => {
				Err(error!(memory_limit_exceeded(budget.used(), budget.limit())))
			}
			_ => Ok(()),
		}
	}

	pub fn hold(&self, bytes: usize) -> Held {
		let memory = match bytes {
			0 => Self::default(),
			_ => self.clone(),
		};
		memory.charge(bytes);
		Held {
			memory,
			bytes,
		}
	}

	fn charge(&self, bytes: usize) {
		if let Some(budget) = &self.0 {
			budget.charge(ByteSize::from_bytes(bytes as u64));
		}
	}

	fn release(&self, bytes: usize) {
		if let Some(budget) = &self.0 {
			budget.release(ByteSize::from_bytes(bytes as u64));
		}
	}
}

#[derive(Debug)]
pub struct Held {
	memory: HeldMemory,
	bytes: usize,
}

impl Clone for Held {
	fn clone(&self) -> Self {
		self.memory.hold(self.bytes)
	}
}

impl Drop for Held {
	fn drop(&mut self) {
		self.memory.release(self.bytes);
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_codec::row::view::{Row, value_heap_size};
use reifydb_model::{error::diagnostic::query::memory_limit_exceeded, util::budget::MemoryBudget};
use reifydb_value::{byte_size::ByteSize, error, error::ValueError, value::Value};

const UNCOUNTED_BYTES_MAX: usize = 64 * 1024;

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

	pub(crate) fn hold_operand(&self, value: &Value) -> Result<Held, ValueError> {
		let bytes = value_heap_size(value);
		let held = self.hold(if bytes > UNCOUNTED_BYTES_MAX {
			bytes
		} else {
			0
		});
		self.check()?;
		Ok(held)
	}

	pub fn growing(&self) -> GrowingRow<'_> {
		GrowingRow {
			memory: self,
			uncounted: 0,
			counted: 0,
		}
	}

	pub fn collect(
		&self,
		capacity: usize,
		values: impl Iterator<Item = Result<Value, ValueError>>,
	) -> Result<Vec<Value>, ValueError> {
		let mut growing = self.growing();
		let mut collected = Vec::with_capacity(capacity);
		for value in values {
			let value = value?;
			growing.add(&value)?;
			collected.push(value);
		}
		Ok(collected)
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

pub struct GrowingRow<'a> {
	memory: &'a HeldMemory,
	uncounted: usize,
	counted: usize,
}

impl GrowingRow<'_> {
	pub fn add_row(&mut self, row: &Row) -> Result<(), ValueError> {
		row.overlay().iter().try_for_each(|value| self.add(value))
	}

	pub fn add(&mut self, value: &Value) -> Result<(), ValueError> {
		self.uncounted += value_heap_size(value);
		if self.uncounted > UNCOUNTED_BYTES_MAX {
			self.memory.charge(self.uncounted);
			self.counted += mem::take(&mut self.uncounted);
			self.memory.check()?;
		}
		Ok(())
	}
}

impl Drop for GrowingRow<'_> {
	fn drop(&mut self) {
		if self.counted > 0 {
			self.memory.release(self.counted);
		}
	}
}

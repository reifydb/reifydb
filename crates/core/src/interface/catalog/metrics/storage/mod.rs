// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::AddAssign;

pub const MVCC_VERSION_SIZE: usize = 10;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MultiStorageMetrics {
	pub estimated_current_key_bytes: u64,

	pub estimated_current_value_bytes: u64,

	pub estimated_historical_key_bytes: u64,

	pub estimated_historical_value_bytes: u64,

	pub estimated_current_count: u64,

	pub estimated_historical_count: u64,
}

impl MultiStorageMetrics {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn estimated_total_bytes(&self) -> u64 {
		self.estimated_current_key_bytes
			+ self.estimated_current_value_bytes
			+ self.estimated_historical_key_bytes
			+ self.estimated_historical_value_bytes
	}

	pub fn estimated_current_bytes(&self) -> u64 {
		self.estimated_current_key_bytes + self.estimated_current_value_bytes
	}

	pub fn estimated_historical_bytes(&self) -> u64 {
		self.estimated_historical_key_bytes + self.estimated_historical_value_bytes
	}

	pub fn estimated_total_count(&self) -> u64 {
		self.estimated_current_count + self.estimated_historical_count
	}

	pub fn record_insert(&mut self, key_bytes: u64, value_bytes: u64) {
		self.estimated_current_key_bytes += key_bytes;
		self.estimated_current_value_bytes += value_bytes;
		self.estimated_current_count += 1;
	}

	pub fn record_update(
		&mut self,
		post_key_bytes: u64,
		post_value_bytes: u64,
		pre_key_bytes: u64,
		pre_value_bytes: u64,
	) {
		self.estimated_current_key_bytes = self.estimated_current_key_bytes.saturating_sub(pre_key_bytes);
		self.estimated_current_value_bytes = self.estimated_current_value_bytes.saturating_sub(pre_value_bytes);
		self.estimated_current_count = self.estimated_current_count.saturating_sub(1);

		self.estimated_historical_key_bytes += pre_key_bytes;
		self.estimated_historical_value_bytes += pre_value_bytes;
		self.estimated_historical_count += 1;

		self.estimated_current_key_bytes += post_key_bytes;
		self.estimated_current_value_bytes += post_value_bytes;
		self.estimated_current_count += 1;
	}

	pub fn record_delete(&mut self, tombstone_key_bytes: u64, pre_key_bytes: u64, pre_value_bytes: u64) {
		self.estimated_current_key_bytes = self.estimated_current_key_bytes.saturating_sub(pre_key_bytes);
		self.estimated_current_value_bytes = self.estimated_current_value_bytes.saturating_sub(pre_value_bytes);
		self.estimated_current_count = self.estimated_current_count.saturating_sub(1);

		self.estimated_historical_key_bytes += pre_key_bytes;
		self.estimated_historical_value_bytes += pre_value_bytes;
		self.estimated_historical_count += 1;

		self.estimated_current_key_bytes += tombstone_key_bytes;
		self.estimated_current_count += 1;
	}

	pub fn record_compaction(&mut self, key_bytes: u64, value_bytes: u64) {
		self.estimated_historical_key_bytes = self.estimated_historical_key_bytes.saturating_sub(key_bytes);
		self.estimated_historical_value_bytes =
			self.estimated_historical_value_bytes.saturating_sub(value_bytes);
		self.estimated_historical_count = self.estimated_historical_count.saturating_sub(1);
	}

	pub fn record_eviction(&mut self, key_bytes: u64, value_bytes: u64, current: bool) {
		if current {
			self.estimated_current_key_bytes = self.estimated_current_key_bytes.saturating_sub(key_bytes);
			self.estimated_current_value_bytes =
				self.estimated_current_value_bytes.saturating_sub(value_bytes);
			self.estimated_current_count = self.estimated_current_count.saturating_sub(1);
		} else {
			self.record_compaction(key_bytes, value_bytes);
		}
	}
}

impl AddAssign for MultiStorageMetrics {
	fn add_assign(&mut self, rhs: Self) {
		self.estimated_current_key_bytes += rhs.estimated_current_key_bytes;
		self.estimated_current_value_bytes += rhs.estimated_current_value_bytes;
		self.estimated_historical_key_bytes += rhs.estimated_historical_key_bytes;
		self.estimated_historical_value_bytes += rhs.estimated_historical_value_bytes;
		self.estimated_current_count += rhs.estimated_current_count;
		self.estimated_historical_count += rhs.estimated_historical_count;
	}
}

#[cfg(test)]
mod tests;

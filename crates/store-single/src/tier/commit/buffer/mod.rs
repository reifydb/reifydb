// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::metrics::{collect::MetricsCollector, sample::MetricsSample};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{byte_size::ByteSize, count::Count, error::ValueError, util::cowvec::CowVec};

use super::memory::storage::MemoryRowStorage;
use crate::tier::{RangeBatch, RangeCursor, TierBackend, TierStorage};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SingleCommitMetrics {
	pub resident_entries: Count,
	pub resident_bytes: ByteSize,
}

#[derive(Clone)]
#[repr(u8)]
pub enum SingleCommitBufferTier {
	Memory(MemoryRowStorage) = 0,
}

impl SingleCommitBufferTier {
	pub fn memory() -> Self {
		SingleCommitBufferTier::Memory(MemoryRowStorage::new())
	}

	pub fn memory_usage(&self) -> (usize, usize) {
		match self {
			SingleCommitBufferTier::Memory(s) => s.memory_usage(),
		}
	}

	pub fn set_without_tombstones(&self, entries: Vec<(EncodedKey, Option<CowVec<u8>>)>) -> Result<(), ValueError> {
		match self {
			SingleCommitBufferTier::Memory(s) => s.set_without_tombstones(entries),
		}
	}

	pub fn remove_tombstones(&self, keys: &[&EncodedKey]) {
		match self {
			SingleCommitBufferTier::Memory(s) => s.remove_tombstones(keys),
		}
	}

	pub fn metrics(&self) -> SingleCommitMetrics {
		let (entries, bytes) = self.memory_usage();
		SingleCommitMetrics {
			resident_entries: Count::new(entries as u64),
			resident_bytes: ByteSize::from_bytes(bytes as u64),
		}
	}
}

impl MetricsCollector for SingleCommitBufferTier {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		let (entries, bytes) = self.memory_usage();
		out.push(MetricsSample::count("store_single::buffer", "resident_entries", entries as u64));
		out.push(MetricsSample::heap(
			"store_single::buffer",
			"resident_bytes",
			ByteSize::from_bytes(bytes as u64),
		));
	}
}

impl TierStorage for SingleCommitBufferTier {
	#[inline]
	fn get(&self, ctx: &TransactionContext, keys: &[&[u8]]) -> Result<Vec<Option<CowVec<u8>>>, ValueError> {
		match self {
			SingleCommitBufferTier::Memory(s) => s.get(ctx, keys),
		}
	}

	#[inline]
	fn get_with_tombstone(
		&self,
		ctx: &TransactionContext,
		keys: &[&[u8]],
	) -> Result<Vec<Option<Option<CowVec<u8>>>>, ValueError> {
		match self {
			SingleCommitBufferTier::Memory(s) => s.get_with_tombstone(ctx, keys),
		}
	}

	#[inline]
	fn set(&self, entries: Vec<(EncodedKey, Option<CowVec<u8>>)>) -> Result<(), ValueError> {
		match self {
			SingleCommitBufferTier::Memory(s) => s.set(entries),
		}
	}

	#[inline]
	fn range_next(
		&self,
		ctx: &TransactionContext,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		match self {
			SingleCommitBufferTier::Memory(s) => s.range_next(ctx, cursor, start, end, batch_size),
		}
	}

	#[inline]
	fn range_rev_next(
		&self,
		ctx: &TransactionContext,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		match self {
			SingleCommitBufferTier::Memory(s) => s.range_rev_next(ctx, cursor, start, end, batch_size),
		}
	}

	#[inline]
	fn ensure_table(&self) -> Result<(), ValueError> {
		match self {
			SingleCommitBufferTier::Memory(s) => s.ensure_table(),
		}
	}

	#[inline]
	fn clear_table(&self) -> Result<(), ValueError> {
		match self {
			SingleCommitBufferTier::Memory(s) => s.clear_table(),
		}
	}
}

impl TierBackend for SingleCommitBufferTier {}

#[cfg(test)]
pub mod tests;

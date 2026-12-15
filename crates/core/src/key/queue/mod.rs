// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_macro::KeyCodec;
use reifydb_value::{
	util::hash::xxh3_64,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use super::KeyTag;
use crate::{
	interface::catalog::id::buffer::QueueId,
	key::{
		any::field::{ByteEncoding, Field, KeyFields, Width},
		bound::{TaggedKeyBound, TaggedKeyBoundRange},
		partition::partition_field,
	},
};

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = Queue)]
pub struct QueueKey {
	pub queue: QueueId,
}

impl QueueKey {
	pub fn new(queue: QueueId) -> Self {
		Self {
			queue,
		}
	}

	pub fn encoded(queue: impl Into<QueueId>) -> EncodedKey {
		Self::new(queue.into()).encode()
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = QueueAttempt)]
pub struct QueueAttemptKey {
	pub queue: QueueId,
	pub row: RowNumber,
	pub attempt: u32,
}

impl QueueAttemptKey {
	pub fn new(queue: impl Into<QueueId>, row: impl Into<RowNumber>, attempt: u32) -> Self {
		Self {
			queue: queue.into(),
			row: row.into(),
			attempt,
		}
	}

	pub fn encoded(queue: impl Into<QueueId>, row: impl Into<RowNumber>, attempt: u32) -> EncodedKey {
		Self::new(queue, row, attempt).encode()
	}

	pub fn item_scan(queue: QueueId, row: RowNumber) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(
			Self::TAG,
			[Field::UDesc(Width::U64, queue.0 as u128), Field::UDesc(Width::U64, row.0 as u128)],
		)
	}

	pub fn queue_scan(queue: QueueId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, queue.0 as u128)])
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = QueueDeduplication)]
pub struct QueueDeduplicationKey {
	pub queue: QueueId,
	pub tail: EncodedKey,
}

impl QueueDeduplicationKey {
	pub fn new(queue: impl Into<QueueId>, tail: impl AsRef<[u8]>) -> Self {
		Self {
			queue: queue.into(),
			tail: EncodedKey::new(tail),
		}
	}

	pub fn encoded(queue: impl Into<QueueId>, tail: impl AsRef<[u8]>) -> EncodedKey {
		Self::new(queue, tail).encode()
	}

	pub fn full_scan(queue: QueueId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, queue.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = QueuePartition)]
pub struct QueuePartitionKey {
	pub queue: QueueId,
	pub spread: u64,
	pub partition: Partition,
}

impl QueuePartitionKey {
	pub fn new(queue: impl Into<QueueId>, partition: Partition) -> Self {
		Self {
			queue: queue.into(),
			spread: xxh3_64(partition.as_bytes()).0,
			partition,
		}
	}

	pub fn encoded(queue: impl Into<QueueId>, partition: Partition) -> EncodedKey {
		Self::new(queue, partition).encode()
	}

	pub fn spread_start(queue: QueueId, spread: u64) -> TaggedKeyBound {
		TaggedKeyBound::prefix(
			Self::TAG,
			[Field::UDesc(Width::U64, queue.0 as u128), Field::UDesc(Width::U64, spread as u128)],
		)
	}

	pub fn queue_scan(queue: QueueId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, queue.0 as u128)])
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = QueueItemState)]
pub struct QueueItemStateKey {
	pub queue: QueueId,
	pub partition: Partition,
	pub row: RowNumber,
}

impl QueueItemStateKey {
	pub fn new(queue: impl Into<QueueId>, partition: Partition, row: impl Into<RowNumber>) -> Self {
		Self {
			queue: queue.into(),
			partition,
			row: row.into(),
		}
	}

	pub fn encoded(queue: impl Into<QueueId>, partition: Partition, row: impl Into<RowNumber>) -> EncodedKey {
		Self {
			queue: queue.into(),
			partition,
			row: row.into(),
		}
		.encode()
	}

	pub fn partition_scan(queue: QueueId, partition: Partition) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(
			Self::TAG,
			[Field::UDesc(Width::U64, queue.0 as u128), partition_field(&partition)],
		)
	}

	pub fn queue_scan(queue: QueueId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, queue.0 as u128)])
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = QueueDue)]
pub struct QueueDueKey {
	pub queue: QueueId,
	pub partition: Partition,
	pub due: DateTime,
	pub row: RowNumber,
}

impl QueueDueKey {
	pub fn new(queue: impl Into<QueueId>, partition: Partition, due: DateTime, row: impl Into<RowNumber>) -> Self {
		Self {
			queue: queue.into(),
			partition,
			due,
			row: row.into(),
		}
	}

	pub fn encoded(
		queue: impl Into<QueueId>,
		partition: Partition,
		due: DateTime,
		row: impl Into<RowNumber>,
	) -> EncodedKey {
		Self::new(queue, partition, due, row).encode()
	}

	pub fn partition_scan(queue: QueueId, partition: Partition) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(
			Self::TAG,
			[Field::UDesc(Width::U64, queue.0 as u128), partition_field(&partition)],
		)
	}

	pub fn queue_scan(queue: QueueId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, queue.0 as u128)])
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = QueueKeyActive)]
pub struct QueueKeyActiveKey {
	pub queue: QueueId,
	pub partition: Partition,
	pub key_hash: u64,
	pub row: RowNumber,
}

impl QueueKeyActiveKey {
	pub fn new(queue: impl Into<QueueId>, partition: Partition, key_hash: u64, row: impl Into<RowNumber>) -> Self {
		Self {
			queue: queue.into(),
			partition,
			key_hash,
			row: row.into(),
		}
	}

	pub fn encoded(
		queue: impl Into<QueueId>,
		partition: Partition,
		key_hash: u64,
		row: impl Into<RowNumber>,
	) -> EncodedKey {
		Self {
			queue: queue.into(),
			partition,
			key_hash,
			row: row.into(),
		}
		.encode()
	}

	pub fn key_scan(queue: QueueId, partition: Partition, key_hash: u64) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(
			Self::TAG,
			[
				Field::UDesc(Width::U64, queue.0 as u128),
				partition_field(&partition),
				Field::UDesc(Width::U64, key_hash as u128),
			],
		)
	}

	pub fn partition_scan(queue: QueueId, partition: Partition) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(
			Self::TAG,
			[Field::UDesc(Width::U64, queue.0 as u128), partition_field(&partition)],
		)
	}

	pub fn queue_scan(queue: QueueId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, queue.0 as u128)])
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[cfg(test)]
mod tests;

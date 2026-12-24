// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt,
	fmt::{Display, Formatter},
	ops::Deref,
};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Visitor};

use crate::interface::catalog::id::durability::Durability;

#[derive(Debug, Copy, Clone, PartialOrd, PartialEq, Ord, Eq, Hash, Serialize, Deserialize)]
pub struct RingBufferId {
	number: u64,
	durability: Durability,
}

impl RingBufferId {
	pub const fn new(number: u64, durability: Durability) -> Self {
		Self {
			number,
			durability,
		}
	}

	pub const fn persistent(number: u64) -> Self {
		Self::new(number, Durability::Persistent)
	}

	pub const fn volatile(number: u64) -> Self {
		Self::new(number, Durability::Volatile)
	}

	pub const fn number(&self) -> u64 {
		self.number
	}

	pub const fn durability(&self) -> Durability {
		self.durability
	}
}

impl RingBufferId {
	pub const REQUEST_HISTORY: RingBufferId = RingBufferId::persistent(1);
	pub const STATEMENT_STATS: RingBufferId = RingBufferId::persistent(2);
}

impl Display for RingBufferId {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		Display::fmt(&self.number, f)
	}
}

#[repr(transparent)]
#[derive(Debug, Copy, Clone, PartialOrd, PartialEq, Ord, Eq, Hash)]
pub struct QueueId(pub u64);

impl Display for QueueId {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		Display::fmt(&self.0, f)
	}
}

impl Deref for QueueId {
	type Target = u64;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl PartialEq<u64> for QueueId {
	fn eq(&self, other: &u64) -> bool {
		self.0.eq(other)
	}
}

impl From<QueueId> for u64 {
	fn from(value: QueueId) -> Self {
		value.0
	}
}

impl QueueId {
	#[inline]
	pub fn to_u64(self) -> u64 {
		self.0
	}
}

impl From<i32> for QueueId {
	fn from(value: i32) -> Self {
		Self(value as u64)
	}
}

impl From<u64> for QueueId {
	fn from(value: u64) -> Self {
		Self(value)
	}
}

impl Serialize for QueueId {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		serializer.serialize_u64(self.0)
	}
}

impl<'de> Deserialize<'de> for QueueId {
	fn deserialize<D>(deserializer: D) -> Result<QueueId, D::Error>
	where
		D: Deserializer<'de>,
	{
		struct U64Visitor;

		impl Visitor<'_> for U64Visitor {
			type Value = QueueId;

			fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
				formatter.write_str("an unsigned 64-bit number")
			}

			fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
				Ok(QueueId(value))
			}
		}

		deserializer.deserialize_u64(U64Visitor)
	}
}

#[derive(Debug, Copy, Clone, PartialOrd, PartialEq, Ord, Eq, Hash, Serialize, Deserialize)]
pub struct SeriesId {
	number: u64,
	durability: Durability,
}

impl SeriesId {
	pub const fn new(number: u64, durability: Durability) -> Self {
		Self {
			number,
			durability,
		}
	}

	pub const fn persistent(number: u64) -> Self {
		Self::new(number, Durability::Persistent)
	}

	pub const fn volatile(number: u64) -> Self {
		Self::new(number, Durability::Volatile)
	}

	pub const fn number(&self) -> u64 {
		self.number
	}

	pub const fn durability(&self) -> Durability {
		self.durability
	}
}

impl Display for SeriesId {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		Display::fmt(&self.number, f)
	}
}

impl SeriesId {
	pub const RUNTIME_MEMORY_SNAPSHOTS: SeriesId = SeriesId::persistent(1024);
	pub const RUNTIME_MVCC_SNAPSHOTS: SeriesId = SeriesId::persistent(1025);
	pub const RUNTIME_OPERATORS_SNAPSHOTS: SeriesId = SeriesId::persistent(1026);
	pub const PROFILER_SPANS_SNAPSHOTS: SeriesId = SeriesId::persistent(1027);
	pub const INSTRUMENTS_SNAPSHOTS: SeriesId = SeriesId::persistent(1028);
	pub const EPOCH_SNAPSHOTS: SeriesId = SeriesId::persistent(1030);
	pub const LIFECYCLE_SNAPSHOTS: SeriesId = SeriesId::persistent(1031);
	pub const FLOW_LATENCY_SNAPSHOTS: SeriesId = SeriesId::persistent(1036);
}

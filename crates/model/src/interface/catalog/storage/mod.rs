// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::interface::catalog::{
	id::{
		RESERVED_USER_ID_START,
		buffer::{QueueId, RingBufferId, SeriesId},
		durability::Durability,
		object::{TableId, ViewId},
	},
	object::ObjectId,
};

#[derive(Debug, Copy, Clone, PartialOrd, PartialEq, Ord, Eq, Hash, Serialize, Deserialize)]
pub enum StorageId {
	Table(TableId),
	View(ViewId),
	RingBuffer(RingBufferId),
	Series(SeriesId),
	Queue(QueueId),
}

impl fmt::Display for StorageId {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "{}", self.as_u64())
	}
}

impl StorageId {
	pub fn table(id: impl Into<TableId>) -> Self {
		StorageId::Table(id.into())
	}

	pub fn view(id: impl Into<ViewId>) -> Self {
		StorageId::View(id.into())
	}

	pub fn ringbuffer(id: impl Into<RingBufferId>) -> Self {
		StorageId::RingBuffer(id.into())
	}

	pub fn series(id: impl Into<SeriesId>) -> Self {
		StorageId::Series(id.into())
	}

	pub fn queue(id: impl Into<QueueId>) -> Self {
		StorageId::Queue(id.into())
	}

	pub fn type_tag(&self) -> u8 {
		ObjectId::from(*self).type_tag()
	}

	pub fn from_type_tag(tag: u8, id: u64) -> Option<Self> {
		Self::from_object(ObjectId::from_type_tag(tag, id)?)
	}

	pub fn from_object(object: ObjectId) -> Option<Self> {
		match object {
			ObjectId::Table(id) => Some(StorageId::Table(id)),
			ObjectId::View(id) => Some(StorageId::View(id)),
			ObjectId::RingBuffer(id) => Some(StorageId::RingBuffer(id)),
			ObjectId::Series(id) => Some(StorageId::Series(id)),
			ObjectId::Queue(id) => Some(StorageId::Queue(id)),
			_ => None,
		}
	}

	pub fn durability(&self) -> Durability {
		match self {
			StorageId::Table(id) => id.durability(),
			StorageId::RingBuffer(id) => id.durability(),
			StorageId::Series(id) => id.durability(),
			StorageId::View(_) | StorageId::Queue(_) => Durability::Persistent,
		}
	}

	pub fn is_system(&self) -> bool {
		self.as_u64() < RESERVED_USER_ID_START
	}

	pub fn as_u64(&self) -> u64 {
		match self {
			StorageId::Table(id) => id.number(),
			StorageId::View(id) => id.0,
			StorageId::RingBuffer(id) => id.number(),
			StorageId::Series(id) => id.number(),
			StorageId::Queue(id) => id.0,
		}
	}
}

impl From<StorageId> for ObjectId {
	fn from(storage: StorageId) -> Self {
		match storage {
			StorageId::Table(id) => ObjectId::Table(id),
			StorageId::View(id) => ObjectId::View(id),
			StorageId::RingBuffer(id) => ObjectId::RingBuffer(id),
			StorageId::Series(id) => ObjectId::Series(id),
			StorageId::Queue(id) => ObjectId::Queue(id),
		}
	}
}

impl From<TableId> for StorageId {
	fn from(id: TableId) -> Self {
		StorageId::Table(id)
	}
}

impl From<ViewId> for StorageId {
	fn from(id: ViewId) -> Self {
		StorageId::View(id)
	}
}

impl From<RingBufferId> for StorageId {
	fn from(id: RingBufferId) -> Self {
		StorageId::RingBuffer(id)
	}
}

impl From<SeriesId> for StorageId {
	fn from(id: SeriesId) -> Self {
		StorageId::Series(id)
	}
}

impl From<QueueId> for StorageId {
	fn from(id: QueueId) -> Self {
		StorageId::Queue(id)
	}
}

impl PartialEq<TableId> for StorageId {
	fn eq(&self, other: &TableId) -> bool {
		matches!(self, StorageId::Table(id) if id == other)
	}
}

impl PartialEq<ViewId> for StorageId {
	fn eq(&self, other: &ViewId) -> bool {
		matches!(self, StorageId::View(id) if id.0 == other.0)
	}
}

impl PartialEq<RingBufferId> for StorageId {
	fn eq(&self, other: &RingBufferId) -> bool {
		matches!(self, StorageId::RingBuffer(id) if id == other)
	}
}

impl PartialEq<SeriesId> for StorageId {
	fn eq(&self, other: &SeriesId) -> bool {
		matches!(self, StorageId::Series(id) if id == other)
	}
}

#[cfg(test)]
mod tests;

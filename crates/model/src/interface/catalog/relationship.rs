// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

use crate::interface::catalog::{
	id::{
		buffer::{RingBufferId, SeriesId},
		column::ColumnId,
		object::{NamespaceId, RelationshipId, TableId, ViewId},
	},
	storage::StorageId,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RelationshipCardinality {
	OneToOne,
	ManyToOne,
	OneToMany,
	ManyToMany,
}

impl RelationshipCardinality {
	pub fn as_str(&self) -> &'static str {
		match self {
			RelationshipCardinality::OneToOne => "1:1",
			RelationshipCardinality::ManyToOne => "N:1",
			RelationshipCardinality::OneToMany => "1:N",
			RelationshipCardinality::ManyToMany => "N:M",
		}
	}

	pub fn from_code(code: u8) -> Option<Self> {
		match code {
			0 => Some(RelationshipCardinality::OneToOne),
			1 => Some(RelationshipCardinality::ManyToOne),
			2 => Some(RelationshipCardinality::OneToMany),
			3 => Some(RelationshipCardinality::ManyToMany),
			_ => None,
		}
	}

	pub fn as_code(&self) -> u8 {
		match self {
			RelationshipCardinality::OneToOne => 0,
			RelationshipCardinality::ManyToOne => 1,
			RelationshipCardinality::OneToMany => 2,
			RelationshipCardinality::ManyToMany => 3,
		}
	}

	pub fn requires_junction(&self) -> bool {
		matches!(self, Self::ManyToMany)
	}

	pub fn is_list(&self) -> bool {
		matches!(self, Self::OneToMany | Self::ManyToMany)
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum RelationshipObject {
	Table(TableId),
	View(ViewId),
	Series(SeriesId),
	RingBuffer(RingBufferId),
}

impl RelationshipObject {
	pub fn number(&self) -> u64 {
		match self {
			RelationshipObject::Table(id) => id.number(),
			RelationshipObject::View(id) => id.0,
			RelationshipObject::Series(id) => id.number(),
			RelationshipObject::RingBuffer(id) => id.number(),
		}
	}
}

impl From<TableId> for RelationshipObject {
	fn from(id: TableId) -> Self {
		RelationshipObject::Table(id)
	}
}

impl From<ViewId> for RelationshipObject {
	fn from(id: ViewId) -> Self {
		RelationshipObject::View(id)
	}
}

impl From<SeriesId> for RelationshipObject {
	fn from(id: SeriesId) -> Self {
		RelationshipObject::Series(id)
	}
}

impl From<RingBufferId> for RelationshipObject {
	fn from(id: RingBufferId) -> Self {
		RelationshipObject::RingBuffer(id)
	}
}

impl From<RelationshipObject> for StorageId {
	fn from(object: RelationshipObject) -> Self {
		match object {
			RelationshipObject::Table(id) => StorageId::Table(id),
			RelationshipObject::View(id) => StorageId::View(id),
			RelationshipObject::Series(id) => StorageId::Series(id),
			RelationshipObject::RingBuffer(id) => StorageId::RingBuffer(id),
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelationshipJunction {
	pub object: RelationshipObject,
	pub source_column: ColumnId,
	pub target_column: ColumnId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Relationship {
	pub id: RelationshipId,
	pub namespace: NamespaceId,
	pub name: String,
	pub source: RelationshipObject,
	pub source_column: ColumnId,
	pub target: RelationshipObject,
	pub target_column: ColumnId,
	pub junction: Option<RelationshipJunction>,
	pub cardinality: RelationshipCardinality,
}

impl Relationship {
	pub fn joins(&self, object: impl Into<RelationshipObject>) -> bool {
		let object = object.into();
		self.source == object
			|| self.target == object
			|| self.junction.as_ref().is_some_and(|junction| junction.object == object)
	}

	pub fn joins_column(&self, column: ColumnId) -> bool {
		self.source_column == column
			|| self.target_column == column
			|| self.junction.as_ref().is_some_and(|junction| junction.joins_column(column))
	}
}

impl RelationshipJunction {
	fn joins_column(&self, column: ColumnId) -> bool {
		self.source_column == column || self.target_column == column
	}
}

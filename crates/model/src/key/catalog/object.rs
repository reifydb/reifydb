// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_macro::KeyCodec;
use reifydb_value::value::sumtype::SumTypeId;

use crate::{
	interface::catalog::id::{
		column::{ColumnId, ColumnPropertyId},
		connector::{SinkId, SourceId},
		object::{DurableSubscriptionId, RelationshipId, TableId, ViewId, WindowedViewGroupId},
	},
	key::{
		any::field::{Field, KeyFields, Width},
		bound::TaggedKeyBoundRange,
		catalog::{KeyDeserializerCatalogExt, KeySerializerCatalogExt},
		tag::KeyTag,
	},
};

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = SumType)]
pub struct SumTypeKey {
	pub sumtype: SumTypeId,
}

impl SumTypeKey {
	pub fn new(sumtype: SumTypeId) -> Self {
		Self {
			sumtype,
		}
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = View)]
pub struct ViewKey {
	pub view: ViewId,
}

impl ViewKey {
	pub fn new(view: impl Into<ViewId>) -> Self {
		Self {
			view: view.into(),
		}
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = ViewRingBuffer)]
pub struct ViewRingBufferKey {
	pub view: ViewId,
}

impl ViewRingBufferKey {
	pub fn new(view: impl Into<ViewId>) -> Self {
		Self {
			view: view.into(),
		}
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = ViewQueue)]
pub struct ViewQueueKey {
	pub view: ViewId,
}

impl ViewQueueKey {
	pub fn new(view: impl Into<ViewId>) -> Self {
		Self {
			view: view.into(),
		}
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = Table)]
pub struct TableKey {
	pub table: TableId,
}

impl TableKey {
	pub fn new(table: impl Into<TableId>) -> Self {
		Self {
			table: table.into(),
		}
	}

	pub fn encoded(table: impl Into<TableId>) -> EncodedKey {
		Self::new(table).encode()
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = Source)]
pub struct SourceKey {
	pub source: SourceId,
}

impl SourceKey {
	pub fn new(source: impl Into<SourceId>) -> Self {
		Self {
			source: source.into(),
		}
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = Sink)]
pub struct SinkKey {
	pub sink: SinkId,
}

impl SinkKey {
	pub fn new(sink: impl Into<SinkId>) -> Self {
		Self {
			sink: sink.into(),
		}
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = WindowedViewGroup)]
pub struct WindowedViewGroupKey {
	pub windowed_view_group: WindowedViewGroupId,
}

impl WindowedViewGroupKey {
	pub fn new(windowed_view_group: impl Into<WindowedViewGroupId>) -> Self {
		Self {
			windowed_view_group: windowed_view_group.into(),
		}
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = DurableSubscription)]
pub struct DurableSubscriptionKey {
	pub durable_subscription: DurableSubscriptionId,
}

impl DurableSubscriptionKey {
	pub fn new(durable_subscription: impl Into<DurableSubscriptionId>) -> Self {
		Self {
			durable_subscription: durable_subscription.into(),
		}
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = Relationship)]
pub struct RelationshipKey {
	pub relationship: RelationshipId,
}

impl RelationshipKey {
	pub fn new(relationship: impl Into<RelationshipId>) -> Self {
		Self {
			relationship: relationship.into(),
		}
	}

	pub fn encoded(relationship: impl Into<RelationshipId>) -> EncodedKey {
		Self::new(relationship).encode()
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = ColumnProperty)]
pub struct ColumnPropertyKey {
	pub column: ColumnId,
	pub property: ColumnPropertyId,
}

impl ColumnPropertyKey {
	pub fn new(column: impl Into<ColumnId>, property: impl Into<ColumnPropertyId>) -> Self {
		Self {
			column: column.into(),
			property: property.into(),
		}
	}

	pub fn encoded(column: impl Into<ColumnId>, property: impl Into<ColumnPropertyId>) -> EncodedKey {
		Self::new(column, property).encode()
	}

	pub fn full_scan(column: ColumnId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, column.0 as u128)])
	}

	pub fn between(first: ColumnId, last: ColumnId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::numbers(Self::TAG, first.0, last.0)
	}
}

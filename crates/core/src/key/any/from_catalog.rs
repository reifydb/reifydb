// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::key::{
	any::TaggedKey,
	catalog::{
		dictionary::{DictionaryEntryIndexKey, DictionaryEntryKey, DictionaryKey},
		handler::{HandlerKey, VariantHandlerKey},
		index::{IndexEntryKey, IndexKey, PrimaryKeyKey},
		object::{ColumnPropertyKey, SumTypeKey, TableKey, ViewKey, ViewQueueKey, ViewRingBufferKey},
	},
	column::{ColumnKey, ColumnSequenceKey, ColumnsKey},
	flow::{FlowEdgeByFlowKey, FlowEdgeKey, FlowKey, FlowVersionKey},
	namespace::{
		NamespaceDictionaryKey, NamespaceFlowKey, NamespaceHandlerKey, NamespaceKey, NamespaceRingBufferKey,
		NamespaceSeriesKey, NamespaceSumTypeKey, NamespaceTableKey, NamespaceViewKey,
	},
	operator::{
		key::{OperatorByFlowKey, OperatorKey},
		state::OperatorStateKey,
	},
	output_watermark::OutputWatermarkKey,
	ringbuffer::{
		RingBufferEvictionKey, RingBufferKey, RingBufferMetadataKey, SeriesEvictionKey, TableEvictionKey,
		ViewEvictionKey,
	},
	row::{
		RowKey,
		meta::{RowSequenceKey, RowShapeFieldKey, RowShapeKey},
	},
	series::{SeriesKey, SeriesPartitionMetadataKey},
	system::{SystemSequenceKey, SystemVersionKey},
};
impl From<NamespaceKey> for TaggedKey {
	fn from(key: NamespaceKey) -> Self {
		Self::Namespace(key)
	}
}

impl From<TableKey> for TaggedKey {
	fn from(key: TableKey) -> Self {
		Self::Table(key)
	}
}

impl From<RowKey> for TaggedKey {
	fn from(key: RowKey) -> Self {
		Self::Row(key)
	}
}

impl From<NamespaceTableKey> for TaggedKey {
	fn from(key: NamespaceTableKey) -> Self {
		Self::NamespaceTable(key)
	}
}

impl From<SystemSequenceKey> for TaggedKey {
	fn from(key: SystemSequenceKey) -> Self {
		Self::SystemSequence(key)
	}
}

impl From<ColumnsKey> for TaggedKey {
	fn from(key: ColumnsKey) -> Self {
		Self::Columns(key)
	}
}

impl From<ColumnKey> for TaggedKey {
	fn from(key: ColumnKey) -> Self {
		Self::Column(key)
	}
}

impl From<RowSequenceKey> for TaggedKey {
	fn from(key: RowSequenceKey) -> Self {
		Self::RowSequence(key)
	}
}

impl From<ColumnPropertyKey> for TaggedKey {
	fn from(key: ColumnPropertyKey) -> Self {
		Self::ColumnProperty(key)
	}
}

impl From<SystemVersionKey> for TaggedKey {
	fn from(key: SystemVersionKey) -> Self {
		Self::SystemVersion(key)
	}
}

impl From<IndexKey> for TaggedKey {
	fn from(key: IndexKey) -> Self {
		Self::Index(key)
	}
}

impl From<IndexEntryKey> for TaggedKey {
	fn from(key: IndexEntryKey) -> Self {
		Self::IndexEntry(key)
	}
}

impl From<ColumnSequenceKey> for TaggedKey {
	fn from(key: ColumnSequenceKey) -> Self {
		Self::ColumnSequence(key)
	}
}

impl From<ViewKey> for TaggedKey {
	fn from(key: ViewKey) -> Self {
		Self::View(key)
	}
}

impl From<ViewRingBufferKey> for TaggedKey {
	fn from(key: ViewRingBufferKey) -> Self {
		Self::ViewRingBuffer(key)
	}
}

impl From<ViewQueueKey> for TaggedKey {
	fn from(key: ViewQueueKey) -> Self {
		Self::ViewQueue(key)
	}
}

impl From<NamespaceViewKey> for TaggedKey {
	fn from(key: NamespaceViewKey) -> Self {
		Self::NamespaceView(key)
	}
}

impl From<PrimaryKeyKey> for TaggedKey {
	fn from(key: PrimaryKeyKey) -> Self {
		Self::PrimaryKey(key)
	}
}

impl From<OperatorStateKey> for TaggedKey {
	fn from(key: OperatorStateKey) -> Self {
		Self::OperatorState(key)
	}
}

impl From<RingBufferKey> for TaggedKey {
	fn from(key: RingBufferKey) -> Self {
		Self::RingBuffer(key)
	}
}

impl From<NamespaceRingBufferKey> for TaggedKey {
	fn from(key: NamespaceRingBufferKey) -> Self {
		Self::NamespaceRingBuffer(key)
	}
}

impl From<RingBufferMetadataKey> for TaggedKey {
	fn from(key: RingBufferMetadataKey) -> Self {
		Self::RingBufferMetadata(key)
	}
}

impl From<FlowKey> for TaggedKey {
	fn from(key: FlowKey) -> Self {
		Self::Flow(key)
	}
}

impl From<NamespaceFlowKey> for TaggedKey {
	fn from(key: NamespaceFlowKey) -> Self {
		Self::NamespaceFlow(key)
	}
}

impl From<OperatorKey> for TaggedKey {
	fn from(key: OperatorKey) -> Self {
		Self::Operator(key)
	}
}

impl From<OperatorByFlowKey> for TaggedKey {
	fn from(key: OperatorByFlowKey) -> Self {
		Self::OperatorByFlow(key)
	}
}

impl From<FlowEdgeKey> for TaggedKey {
	fn from(key: FlowEdgeKey) -> Self {
		Self::FlowEdge(key)
	}
}

impl From<FlowEdgeByFlowKey> for TaggedKey {
	fn from(key: FlowEdgeByFlowKey) -> Self {
		Self::FlowEdgeByFlow(key)
	}
}

impl From<OutputWatermarkKey> for TaggedKey {
	fn from(key: OutputWatermarkKey) -> Self {
		Self::OutputWatermark(key)
	}
}

impl From<DictionaryKey> for TaggedKey {
	fn from(key: DictionaryKey) -> Self {
		Self::Dictionary(key)
	}
}

impl From<DictionaryEntryKey> for TaggedKey {
	fn from(key: DictionaryEntryKey) -> Self {
		Self::DictionaryEntry(key)
	}
}

impl From<DictionaryEntryIndexKey> for TaggedKey {
	fn from(key: DictionaryEntryIndexKey) -> Self {
		Self::DictionaryEntryIndex(key)
	}
}

impl From<NamespaceDictionaryKey> for TaggedKey {
	fn from(key: NamespaceDictionaryKey) -> Self {
		Self::NamespaceDictionary(key)
	}
}

impl From<FlowVersionKey> for TaggedKey {
	fn from(key: FlowVersionKey) -> Self {
		Self::FlowVersion(key)
	}
}

impl From<RowShapeKey> for TaggedKey {
	fn from(key: RowShapeKey) -> Self {
		Self::RowShape(key)
	}
}

impl From<RowShapeFieldKey> for TaggedKey {
	fn from(key: RowShapeFieldKey) -> Self {
		Self::RowShapeField(key)
	}
}

impl From<SumTypeKey> for TaggedKey {
	fn from(key: SumTypeKey) -> Self {
		Self::SumType(key)
	}
}

impl From<NamespaceSumTypeKey> for TaggedKey {
	fn from(key: NamespaceSumTypeKey) -> Self {
		Self::NamespaceSumType(key)
	}
}

impl From<HandlerKey> for TaggedKey {
	fn from(key: HandlerKey) -> Self {
		Self::Handler(key)
	}
}

impl From<NamespaceHandlerKey> for TaggedKey {
	fn from(key: NamespaceHandlerKey) -> Self {
		Self::NamespaceHandler(key)
	}
}

impl From<VariantHandlerKey> for TaggedKey {
	fn from(key: VariantHandlerKey) -> Self {
		Self::VariantHandler(key)
	}
}

impl From<SeriesKey> for TaggedKey {
	fn from(key: SeriesKey) -> Self {
		Self::Series(key)
	}
}

impl From<NamespaceSeriesKey> for TaggedKey {
	fn from(key: NamespaceSeriesKey) -> Self {
		Self::NamespaceSeries(key)
	}
}

impl From<SeriesPartitionMetadataKey> for TaggedKey {
	fn from(key: SeriesPartitionMetadataKey) -> Self {
		Self::SeriesPartitionMetadata(key)
	}
}

impl From<RingBufferEvictionKey> for TaggedKey {
	fn from(key: RingBufferEvictionKey) -> Self {
		Self::RingBufferEviction(key)
	}
}

impl From<ViewEvictionKey> for TaggedKey {
	fn from(key: ViewEvictionKey) -> Self {
		Self::ViewEviction(key)
	}
}

impl From<TableEvictionKey> for TaggedKey {
	fn from(key: TableEvictionKey) -> Self {
		Self::TableEviction(key)
	}
}

impl From<SeriesEvictionKey> for TaggedKey {
	fn from(key: SeriesEvictionKey) -> Self {
		Self::SeriesEviction(key)
	}
}

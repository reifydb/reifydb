// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::key::{
	any::TaggedKey,
	catalog::{
		dictionary::{DictionaryEntryIndexKey, DictionaryEntryKey, DictionaryKey},
		handler::{HandlerKey, TestKey, VariantHandlerKey},
		index::{IndexEntryKey, IndexKey, PrimaryKeyKey},
		object::{ColumnPropertyKey, SumTypeKey, TableKey, ViewKey, ViewQueueKey, ViewRingBufferKey},
	},
	column::{ColumnKey, ColumnSequenceKey, ColumnsKey},
	event_time_watermark::EventTimeWatermarkKey,
	flow::{FlowEdgeByFlowKey, FlowEdgeKey, FlowKey, FlowVersionKey},
	namespace::{
		NamespaceDictionaryKey, NamespaceFlowKey, NamespaceHandlerKey, NamespaceKey, NamespaceRingBufferKey,
		NamespaceSeriesKey, NamespaceSumTypeKey, NamespaceTableKey, NamespaceTestKey, NamespaceViewKey,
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
		meta::{RowSequenceKey, RowShapeFieldKey, RowShapeFingerprintKey, RowShapeKey},
	},
	series::{SeriesKey, SeriesPartitionMetadataKey},
	system::{SystemSequenceKey, SystemVersionKey},
};
impl From<NamespaceKey> for TaggedKey {
	fn from(key: NamespaceKey) -> Self {
		TaggedKey::Namespace(key)
	}
}

impl From<TableKey> for TaggedKey {
	fn from(key: TableKey) -> Self {
		TaggedKey::Table(key)
	}
}

impl From<RowKey> for TaggedKey {
	fn from(key: RowKey) -> Self {
		TaggedKey::Row(key)
	}
}

impl From<NamespaceTableKey> for TaggedKey {
	fn from(key: NamespaceTableKey) -> Self {
		TaggedKey::NamespaceTable(key)
	}
}

impl From<SystemSequenceKey> for TaggedKey {
	fn from(key: SystemSequenceKey) -> Self {
		TaggedKey::SystemSequence(key)
	}
}

impl From<ColumnsKey> for TaggedKey {
	fn from(key: ColumnsKey) -> Self {
		TaggedKey::Columns(key)
	}
}

impl From<ColumnKey> for TaggedKey {
	fn from(key: ColumnKey) -> Self {
		TaggedKey::Column(key)
	}
}

impl From<RowSequenceKey> for TaggedKey {
	fn from(key: RowSequenceKey) -> Self {
		TaggedKey::RowSequence(key)
	}
}

impl From<ColumnPropertyKey> for TaggedKey {
	fn from(key: ColumnPropertyKey) -> Self {
		TaggedKey::ColumnProperty(key)
	}
}

impl From<SystemVersionKey> for TaggedKey {
	fn from(key: SystemVersionKey) -> Self {
		TaggedKey::SystemVersion(key)
	}
}

impl From<IndexKey> for TaggedKey {
	fn from(key: IndexKey) -> Self {
		TaggedKey::Index(key)
	}
}

impl From<IndexEntryKey> for TaggedKey {
	fn from(key: IndexEntryKey) -> Self {
		TaggedKey::IndexEntry(key)
	}
}

impl From<ColumnSequenceKey> for TaggedKey {
	fn from(key: ColumnSequenceKey) -> Self {
		TaggedKey::ColumnSequence(key)
	}
}

impl From<ViewKey> for TaggedKey {
	fn from(key: ViewKey) -> Self {
		TaggedKey::View(key)
	}
}

impl From<ViewRingBufferKey> for TaggedKey {
	fn from(key: ViewRingBufferKey) -> Self {
		TaggedKey::ViewRingBuffer(key)
	}
}

impl From<ViewQueueKey> for TaggedKey {
	fn from(key: ViewQueueKey) -> Self {
		TaggedKey::ViewQueue(key)
	}
}

impl From<NamespaceViewKey> for TaggedKey {
	fn from(key: NamespaceViewKey) -> Self {
		TaggedKey::NamespaceView(key)
	}
}

impl From<PrimaryKeyKey> for TaggedKey {
	fn from(key: PrimaryKeyKey) -> Self {
		TaggedKey::PrimaryKey(key)
	}
}

impl From<OperatorStateKey> for TaggedKey {
	fn from(key: OperatorStateKey) -> Self {
		TaggedKey::OperatorState(key)
	}
}

impl From<RingBufferKey> for TaggedKey {
	fn from(key: RingBufferKey) -> Self {
		TaggedKey::RingBuffer(key)
	}
}

impl From<NamespaceRingBufferKey> for TaggedKey {
	fn from(key: NamespaceRingBufferKey) -> Self {
		TaggedKey::NamespaceRingBuffer(key)
	}
}

impl From<RingBufferMetadataKey> for TaggedKey {
	fn from(key: RingBufferMetadataKey) -> Self {
		TaggedKey::RingBufferMetadata(key)
	}
}

impl From<FlowKey> for TaggedKey {
	fn from(key: FlowKey) -> Self {
		TaggedKey::Flow(key)
	}
}

impl From<NamespaceFlowKey> for TaggedKey {
	fn from(key: NamespaceFlowKey) -> Self {
		TaggedKey::NamespaceFlow(key)
	}
}

impl From<OperatorKey> for TaggedKey {
	fn from(key: OperatorKey) -> Self {
		TaggedKey::Operator(key)
	}
}

impl From<OperatorByFlowKey> for TaggedKey {
	fn from(key: OperatorByFlowKey) -> Self {
		TaggedKey::OperatorByFlow(key)
	}
}

impl From<FlowEdgeKey> for TaggedKey {
	fn from(key: FlowEdgeKey) -> Self {
		TaggedKey::FlowEdge(key)
	}
}

impl From<FlowEdgeByFlowKey> for TaggedKey {
	fn from(key: FlowEdgeByFlowKey) -> Self {
		TaggedKey::FlowEdgeByFlow(key)
	}
}

impl From<OutputWatermarkKey> for TaggedKey {
	fn from(key: OutputWatermarkKey) -> Self {
		TaggedKey::OutputWatermark(key)
	}
}

impl From<EventTimeWatermarkKey> for TaggedKey {
	fn from(key: EventTimeWatermarkKey) -> Self {
		TaggedKey::EventTimeWatermark(key)
	}
}

impl From<DictionaryKey> for TaggedKey {
	fn from(key: DictionaryKey) -> Self {
		TaggedKey::Dictionary(key)
	}
}

impl From<DictionaryEntryKey> for TaggedKey {
	fn from(key: DictionaryEntryKey) -> Self {
		TaggedKey::DictionaryEntry(key)
	}
}

impl From<DictionaryEntryIndexKey> for TaggedKey {
	fn from(key: DictionaryEntryIndexKey) -> Self {
		TaggedKey::DictionaryEntryIndex(key)
	}
}

impl From<NamespaceDictionaryKey> for TaggedKey {
	fn from(key: NamespaceDictionaryKey) -> Self {
		TaggedKey::NamespaceDictionary(key)
	}
}

impl From<FlowVersionKey> for TaggedKey {
	fn from(key: FlowVersionKey) -> Self {
		TaggedKey::FlowVersion(key)
	}
}

impl From<RowShapeKey> for TaggedKey {
	fn from(key: RowShapeKey) -> Self {
		TaggedKey::RowShape(key)
	}
}

impl From<RowShapeFieldKey> for TaggedKey {
	fn from(key: RowShapeFieldKey) -> Self {
		TaggedKey::RowShapeField(key)
	}
}

impl From<RowShapeFingerprintKey> for TaggedKey {
	fn from(key: RowShapeFingerprintKey) -> Self {
		TaggedKey::RowShapeFingerprint(key)
	}
}

impl From<SumTypeKey> for TaggedKey {
	fn from(key: SumTypeKey) -> Self {
		TaggedKey::SumType(key)
	}
}

impl From<NamespaceSumTypeKey> for TaggedKey {
	fn from(key: NamespaceSumTypeKey) -> Self {
		TaggedKey::NamespaceSumType(key)
	}
}

impl From<HandlerKey> for TaggedKey {
	fn from(key: HandlerKey) -> Self {
		TaggedKey::Handler(key)
	}
}

impl From<TestKey> for TaggedKey {
	fn from(key: TestKey) -> Self {
		TaggedKey::Test(key)
	}
}

impl From<NamespaceTestKey> for TaggedKey {
	fn from(key: NamespaceTestKey) -> Self {
		TaggedKey::NamespaceTest(key)
	}
}

impl From<NamespaceHandlerKey> for TaggedKey {
	fn from(key: NamespaceHandlerKey) -> Self {
		TaggedKey::NamespaceHandler(key)
	}
}

impl From<VariantHandlerKey> for TaggedKey {
	fn from(key: VariantHandlerKey) -> Self {
		TaggedKey::VariantHandler(key)
	}
}

impl From<SeriesKey> for TaggedKey {
	fn from(key: SeriesKey) -> Self {
		TaggedKey::Series(key)
	}
}

impl From<NamespaceSeriesKey> for TaggedKey {
	fn from(key: NamespaceSeriesKey) -> Self {
		TaggedKey::NamespaceSeries(key)
	}
}

impl From<SeriesPartitionMetadataKey> for TaggedKey {
	fn from(key: SeriesPartitionMetadataKey) -> Self {
		TaggedKey::SeriesPartitionMetadata(key)
	}
}

impl From<RingBufferEvictionKey> for TaggedKey {
	fn from(key: RingBufferEvictionKey) -> Self {
		TaggedKey::RingBufferEviction(key)
	}
}

impl From<ViewEvictionKey> for TaggedKey {
	fn from(key: ViewEvictionKey) -> Self {
		TaggedKey::ViewEviction(key)
	}
}

impl From<TableEvictionKey> for TaggedKey {
	fn from(key: TableEvictionKey) -> Self {
		TaggedKey::TableEviction(key)
	}
}

impl From<SeriesEvictionKey> for TaggedKey {
	fn from(key: SeriesEvictionKey) -> Self {
		TaggedKey::SeriesEviction(key)
	}
}

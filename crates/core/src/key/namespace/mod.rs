// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_macro::KeyCodec;
use reifydb_value::value::{dictionary::DictionaryId, sumtype::SumTypeId};

use super::KeyTag;
use crate::{
	interface::catalog::{
		flow::FlowId,
		id::{
			buffer::{QueueId, RingBufferId, SeriesId},
			connector::{BindingId, SinkId, SourceId},
			object::{DurableSubscriptionId, NamespaceId, TableId, ViewId, WindowedViewGroupId},
			routine::{HandlerId, ProcedureId, TestId},
		},
	},
	key::{
		any::field::{Field, KeyFields, Width},
		bound::TaggedKeyBoundRange,
		catalog::{KeyDeserializerCatalogExt, KeySerializerCatalogExt},
	},
};

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = Namespace)]
pub struct NamespaceKey {
	pub namespace: NamespaceId,
}

impl NamespaceKey {
	pub fn new(namespace: impl Into<NamespaceId>) -> Self {
		Self {
			namespace: namespace.into(),
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>) -> EncodedKey {
		Self::new(namespace).encode()
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceBinding)]
pub struct NamespaceBindingKey {
	pub namespace: NamespaceId,
	pub binding: BindingId,
}

impl NamespaceBindingKey {
	pub fn new(namespace: impl Into<NamespaceId>, binding: impl Into<BindingId>) -> Self {
		Self {
			namespace: namespace.into(),
			binding: binding.into(),
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, binding: impl Into<BindingId>) -> EncodedKey {
		Self::new(namespace, binding).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceDictionary)]
pub struct NamespaceDictionaryKey {
	pub namespace: NamespaceId,
	pub dictionary: DictionaryId,
}

impl NamespaceDictionaryKey {
	pub fn new(namespace: NamespaceId, dictionary: DictionaryId) -> Self {
		Self {
			namespace,
			dictionary,
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, dictionary: impl Into<DictionaryId>) -> EncodedKey {
		Self::new(namespace.into(), dictionary.into()).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceFlow)]
pub struct NamespaceFlowKey {
	pub namespace: NamespaceId,
	pub flow: FlowId,
}

impl NamespaceFlowKey {
	pub fn new(namespace: impl Into<NamespaceId>, flow: impl Into<FlowId>) -> Self {
		Self {
			namespace: namespace.into(),
			flow: flow.into(),
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, flow: impl Into<FlowId>) -> EncodedKey {
		Self::new(namespace, flow).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceHandler)]
pub struct NamespaceHandlerKey {
	pub namespace: NamespaceId,
	pub handler: HandlerId,
}

impl NamespaceHandlerKey {
	pub fn new(namespace: NamespaceId, handler: HandlerId) -> Self {
		Self {
			namespace,
			handler,
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, handler: impl Into<HandlerId>) -> EncodedKey {
		Self::new(namespace.into(), handler.into()).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceTest)]
pub struct NamespaceTestKey {
	pub namespace: NamespaceId,
	pub test: TestId,
}

impl NamespaceTestKey {
	pub fn new(namespace: NamespaceId, test: TestId) -> Self {
		Self {
			namespace,
			test,
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, test: impl Into<TestId>) -> EncodedKey {
		Self::new(namespace.into(), test.into()).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceProcedure)]
pub struct NamespaceProcedureKey {
	pub namespace: NamespaceId,
	pub procedure: ProcedureId,
}

impl NamespaceProcedureKey {
	pub fn new(namespace: impl Into<NamespaceId>, procedure: impl Into<ProcedureId>) -> Self {
		Self {
			namespace: namespace.into(),
			procedure: procedure.into(),
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, procedure: impl Into<ProcedureId>) -> EncodedKey {
		Self::new(namespace, procedure).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceQueue)]
pub struct NamespaceQueueKey {
	pub namespace: NamespaceId,
	pub queue: QueueId,
}

impl NamespaceQueueKey {
	pub fn new(namespace: NamespaceId, queue: QueueId) -> Self {
		Self {
			namespace,
			queue,
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, queue: impl Into<QueueId>) -> EncodedKey {
		Self::new(namespace.into(), queue.into()).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceRingBuffer)]
pub struct NamespaceRingBufferKey {
	pub namespace: NamespaceId,
	pub ringbuffer: RingBufferId,
}

impl NamespaceRingBufferKey {
	pub fn new(namespace: NamespaceId, ringbuffer: RingBufferId) -> Self {
		Self {
			namespace,
			ringbuffer,
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, ringbuffer: impl Into<RingBufferId>) -> EncodedKey {
		Self::new(namespace.into(), ringbuffer.into()).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceSeries)]
pub struct NamespaceSeriesKey {
	pub namespace: NamespaceId,
	pub series: SeriesId,
}

impl NamespaceSeriesKey {
	pub fn new(namespace: NamespaceId, series: SeriesId) -> Self {
		Self {
			namespace,
			series,
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, series: impl Into<SeriesId>) -> EncodedKey {
		Self::new(namespace.into(), series.into()).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceSink)]
pub struct NamespaceSinkKey {
	pub namespace: NamespaceId,
	pub sink: SinkId,
}

impl NamespaceSinkKey {
	pub fn new(namespace: impl Into<NamespaceId>, sink: impl Into<SinkId>) -> Self {
		Self {
			namespace: namespace.into(),
			sink: sink.into(),
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, sink: impl Into<SinkId>) -> EncodedKey {
		Self::new(namespace, sink).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceWindowedViewGroup)]
pub struct NamespaceWindowedViewGroupKey {
	pub namespace: NamespaceId,
	pub windowed_view_group: WindowedViewGroupId,
}

impl NamespaceWindowedViewGroupKey {
	pub fn new(namespace: impl Into<NamespaceId>, windowed_view_group: impl Into<WindowedViewGroupId>) -> Self {
		Self {
			namespace: namespace.into(),
			windowed_view_group: windowed_view_group.into(),
		}
	}

	pub fn encoded(
		namespace: impl Into<NamespaceId>,
		windowed_view_group: impl Into<WindowedViewGroupId>,
	) -> EncodedKey {
		Self::new(namespace, windowed_view_group).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceDurableSubscription)]
pub struct NamespaceDurableSubscriptionKey {
	pub namespace: NamespaceId,
	pub durable_subscription: DurableSubscriptionId,
}

impl NamespaceDurableSubscriptionKey {
	pub fn new(namespace: impl Into<NamespaceId>, durable_subscription: impl Into<DurableSubscriptionId>) -> Self {
		Self {
			namespace: namespace.into(),
			durable_subscription: durable_subscription.into(),
		}
	}

	pub fn encoded(
		namespace: impl Into<NamespaceId>,
		durable_subscription: impl Into<DurableSubscriptionId>,
	) -> EncodedKey {
		Self::new(namespace, durable_subscription).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceSource)]
pub struct NamespaceSourceKey {
	pub namespace: NamespaceId,
	pub source: SourceId,
}

impl NamespaceSourceKey {
	pub fn new(namespace: impl Into<NamespaceId>, source: impl Into<SourceId>) -> Self {
		Self {
			namespace: namespace.into(),
			source: source.into(),
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, source: impl Into<SourceId>) -> EncodedKey {
		Self::new(namespace, source).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceSumType)]
pub struct NamespaceSumTypeKey {
	pub namespace: NamespaceId,
	pub sumtype: SumTypeId,
}

impl NamespaceSumTypeKey {
	pub fn new(namespace: NamespaceId, sumtype: SumTypeId) -> Self {
		Self {
			namespace,
			sumtype,
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, sumtype: impl Into<SumTypeId>) -> EncodedKey {
		Self::new(namespace.into(), sumtype.into()).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceTable)]
pub struct NamespaceTableKey {
	pub namespace: NamespaceId,
	pub table: TableId,
}

impl NamespaceTableKey {
	pub fn new(namespace: impl Into<NamespaceId>, table: impl Into<TableId>) -> Self {
		Self {
			namespace: namespace.into(),
			table: table.into(),
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, table: impl Into<TableId>) -> EncodedKey {
		Self::new(namespace, table).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = NamespaceView)]
pub struct NamespaceViewKey {
	pub namespace: NamespaceId,
	pub view: ViewId,
}

impl NamespaceViewKey {
	pub fn new(namespace: impl Into<NamespaceId>, view: impl Into<ViewId>) -> Self {
		Self {
			namespace: namespace.into(),
			view: view.into(),
		}
	}

	pub fn encoded(namespace: impl Into<NamespaceId>, view: impl Into<ViewId>) -> EncodedKey {
		Self::new(namespace, view).encode()
	}

	pub fn full_scan(namespace: NamespaceId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, [Field::UDesc(Width::U64, namespace.0 as u128)])
	}
}

#[cfg(test)]
mod tests;

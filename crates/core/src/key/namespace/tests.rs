// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::NamespaceKey;
use crate::interface::catalog::id::object::NamespaceId;

#[test]
fn namespace_key_encode_decode() {
	let key = NamespaceKey {
		namespace: NamespaceId(0xABCD),
	};
	let encoded = key.encode();
	let expected = vec![0xFE, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32];
	assert_eq!(encoded.as_slice(), expected);

	let key = NamespaceKey::decode(&encoded).unwrap();
	assert_eq!(key.namespace, 0xABCD);
}

use super::NamespaceBindingKey;
use crate::interface::catalog::id::connector::BindingId;

#[test]
fn namespace_binding_key_encode_decode() {
	let key = NamespaceBindingKey {
		namespace: NamespaceId(0xABCD),
		binding: BindingId(0x123456789ABCDEF0),
	};
	let encoded = key.encode();
	let decoded = NamespaceBindingKey::decode(&encoded).unwrap();
	assert_eq!(decoded.namespace, NamespaceId(0xABCD));
	assert_eq!(decoded.binding, BindingId(0x123456789ABCDEF0));
	assert_eq!(key, decoded);
}

use std::ops::Bound;

use super::*;

#[test]
fn test_namespace_dictionary_key_encode_decode() {
	let key = NamespaceDictionaryKey {
		namespace: NamespaceId(1025),
		dictionary: DictionaryId(2048),
	};
	let encoded = key.encode();
	let decoded = NamespaceDictionaryKey::decode(&encoded).unwrap();
	assert_eq!(decoded.namespace, key.namespace);
	assert_eq!(decoded.dictionary, key.dictionary);
}

#[test]
fn test_namespace_dictionary_key_full_scan() {
	let range = NamespaceDictionaryKey::full_scan(NamespaceId(1025)).encode();
	assert!(matches!(range.start, Bound::Included(_) | Bound::Excluded(_)));
	assert!(matches!(range.end, Bound::Included(_) | Bound::Excluded(_)));
}

use super::NamespaceFlowKey;
use crate::interface::catalog::flow::FlowId;

#[test]
fn namespace_flow_key_encode_decode() {
	let key = NamespaceFlowKey {
		namespace: NamespaceId(0xABCD),
		flow: FlowId(0x123456789ABCDEF0),
	};
	let encoded = key.encode();
	let decoded = NamespaceFlowKey::decode(&encoded).unwrap();
	assert_eq!(decoded.namespace, NamespaceId(0xABCD));
	assert_eq!(decoded.flow, FlowId(0x123456789ABCDEF0));
	assert_eq!(key, decoded);
}

#[test]
fn namespace_flow_key_order_preserving() {
	let key1 = NamespaceFlowKey {
		namespace: NamespaceId::SYSTEM,
		flow: FlowId(100),
	};
	let key2 = NamespaceFlowKey {
		namespace: NamespaceId::SYSTEM,
		flow: FlowId(200),
	};
	let key3 = NamespaceFlowKey {
		namespace: NamespaceId::DEFAULT,
		flow: FlowId(0),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

use super::NamespaceHandlerKey;
use crate::interface::catalog::id::routine::HandlerId;

#[test]
fn namespace_handler_key_encode_decode() {
	let key = NamespaceHandlerKey {
		namespace: NamespaceId(0xABCD),
		handler: HandlerId(0x123456789ABCDEF0),
	};
	let encoded = key.encode();
	let expected: Vec<u8> = vec![
		0xD3, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32, 0xED, 0xCB, 0xA9, 0x87, 0x65, 0x43, 0x21, 0x0F,
	];
	assert_eq!(encoded.as_slice(), expected);

	let decoded = NamespaceHandlerKey::decode(&encoded).unwrap();
	assert_eq!(decoded.namespace, NamespaceId(0xABCD));
	assert_eq!(decoded.handler, HandlerId(0x123456789ABCDEF0));
}

#[test]
fn namespace_handler_key_order_preserving() {
	let key1 = NamespaceHandlerKey {
		namespace: NamespaceId::SYSTEM,
		handler: HandlerId(100),
	};
	let key2 = NamespaceHandlerKey {
		namespace: NamespaceId::SYSTEM,
		handler: HandlerId(200),
	};
	let key3 = NamespaceHandlerKey {
		namespace: NamespaceId::DEFAULT,
		handler: HandlerId(1),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

use super::NamespaceProcedureKey;
use crate::interface::catalog::id::routine::ProcedureId;

#[test]
fn namespace_procedure_key_encode_decode() {
	let key = NamespaceProcedureKey {
		namespace: NamespaceId(0xABCD),
		procedure: ProcedureId::from_raw(0x123456789ABCDEF0),
	};
	let encoded = key.encode();
	let key = NamespaceProcedureKey::decode(&encoded).unwrap();
	assert_eq!(key.namespace, 0xABCD);
	assert_eq!(key.procedure, 0x123456789ABCDEF0);
}

#[test]
fn namespace_procedure_key_order_preserving() {
	let key1 = NamespaceProcedureKey {
		namespace: NamespaceId::SYSTEM,
		procedure: ProcedureId::persistent(100),
	};
	let key2 = NamespaceProcedureKey {
		namespace: NamespaceId::SYSTEM,
		procedure: ProcedureId::persistent(200),
	};
	let key3 = NamespaceProcedureKey {
		namespace: NamespaceId::DEFAULT,
		procedure: ProcedureId::persistent(0),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

#[test]
fn test_encode_decode_roundtrip() {
	let encoded = NamespaceQueueKey::encoded(NamespaceId(3), QueueId(42));
	let decoded = NamespaceQueueKey::decode(&encoded).unwrap();
	assert_eq!(decoded.namespace, NamespaceId(3));
	assert_eq!(decoded.queue, QueueId(42));
}

#[test]
fn test_full_scan_contains_only_the_target_namespace() {
	let range = NamespaceQueueKey::full_scan(NamespaceId(3)).encode();
	let Bound::Included(start) = &range.start else {
		panic!("expected an included start bound")
	};
	let Bound::Excluded(end) = &range.end else {
		panic!("expected an excluded end bound")
	};

	assert!(start.as_slice() < end.as_slice(), "the range must be non-empty under byte order");

	for queue in [QueueId(1), QueueId(u64::MAX)] {
		let inside = NamespaceQueueKey::encoded(NamespaceId(3), queue);
		assert!(
			inside.as_slice() >= start.as_slice() && inside.as_slice() < end.as_slice(),
			"queue {queue:?} in namespace 3 must fall inside the scan range"
		);
	}

	for namespace in [NamespaceId(2), NamespaceId(4)] {
		let neighbour = NamespaceQueueKey::encoded(namespace, QueueId(1));
		assert!(
			neighbour.as_slice() < start.as_slice() || neighbour.as_slice() >= end.as_slice(),
			"namespace {namespace:?} must fall outside namespace 3's scan range"
		);
	}
}

use super::NamespaceRingBufferKey;
use crate::interface::catalog::id::buffer::RingBufferId;

#[test]
fn namespace_ring_buffer_key_encode_decode() {
	let key = NamespaceRingBufferKey::new(NamespaceId(0xABCD), RingBufferId::persistent(0x123456789ABCDEF0));
	let encoded = key.encode();
	let decoded = NamespaceRingBufferKey::decode(&encoded).unwrap();
	assert_eq!(decoded.namespace, NamespaceId(0xABCD));
	assert_eq!(decoded.ringbuffer, RingBufferId::persistent(0x123456789ABCDEF0));
	assert_eq!(key, decoded);
}

#[test]
fn namespace_ring_buffer_key_order_preserving() {
	let key1 = NamespaceRingBufferKey::new(NamespaceId::SYSTEM, RingBufferId::persistent(100));
	let key2 = NamespaceRingBufferKey::new(NamespaceId::SYSTEM, RingBufferId::persistent(200));
	let key3 = NamespaceRingBufferKey::new(NamespaceId::DEFAULT, RingBufferId::persistent(0));

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

use super::NamespaceSeriesKey;
use crate::interface::catalog::id::buffer::SeriesId;

#[test]
fn namespace_series_key_encode_decode() {
	let key = NamespaceSeriesKey::new(NamespaceId(0xABCD), SeriesId::persistent(0x123456789ABCDEF0));
	let encoded = key.encode();
	let decoded = NamespaceSeriesKey::decode(&encoded).unwrap();
	assert_eq!(decoded.namespace, NamespaceId(0xABCD));
	assert_eq!(decoded.series, SeriesId::persistent(0x123456789ABCDEF0));
	assert_eq!(key, decoded);
}

#[test]
fn namespace_series_key_order_preserving() {
	let key1 = NamespaceSeriesKey::new(NamespaceId::SYSTEM, SeriesId::persistent(100));
	let key2 = NamespaceSeriesKey::new(NamespaceId::SYSTEM, SeriesId::persistent(200));
	let key3 = NamespaceSeriesKey::new(NamespaceId::DEFAULT, SeriesId::persistent(0));

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

use super::NamespaceSinkKey;
use crate::interface::catalog::id::connector::SinkId;

#[test]
fn namespace_sink_key_encode_decode() {
	let key = NamespaceSinkKey {
		namespace: NamespaceId(0xABCD),
		sink: SinkId(0x123456789ABCDEF0),
	};
	let encoded = key.encode();
	let decoded = NamespaceSinkKey::decode(&encoded).unwrap();
	assert_eq!(decoded.namespace, NamespaceId(0xABCD));
	assert_eq!(decoded.sink, SinkId(0x123456789ABCDEF0));
	assert_eq!(key, decoded);
}

#[test]
fn namespace_sink_key_order_preserving() {
	let key1 = NamespaceSinkKey {
		namespace: NamespaceId::SYSTEM,
		sink: SinkId(100),
	};
	let key2 = NamespaceSinkKey {
		namespace: NamespaceId::SYSTEM,
		sink: SinkId(200),
	};
	let key3 = NamespaceSinkKey {
		namespace: NamespaceId::DEFAULT,
		sink: SinkId(0),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

use super::NamespaceWindowedViewGroupKey;
use crate::interface::catalog::id::object::WindowedViewGroupId;

#[test]
fn namespace_windowed_view_group_key_encode_decode() {
	let key = NamespaceWindowedViewGroupKey {
		namespace: NamespaceId(0xABCD),
		windowed_view_group: WindowedViewGroupId(0x123456789ABCDEF0),
	};
	let encoded = key.encode();
	let decoded = NamespaceWindowedViewGroupKey::decode(&encoded).unwrap();
	assert_eq!(decoded.namespace, NamespaceId(0xABCD));
	assert_eq!(decoded.windowed_view_group, WindowedViewGroupId(0x123456789ABCDEF0));
	assert_eq!(key, decoded);
}

#[test]
fn namespace_windowed_view_group_key_order_preserving() {
	let key1 = NamespaceWindowedViewGroupKey {
		namespace: NamespaceId::SYSTEM,
		windowed_view_group: WindowedViewGroupId(100),
	};
	let key2 = NamespaceWindowedViewGroupKey {
		namespace: NamespaceId::SYSTEM,
		windowed_view_group: WindowedViewGroupId(200),
	};
	let key3 = NamespaceWindowedViewGroupKey {
		namespace: NamespaceId::DEFAULT,
		windowed_view_group: WindowedViewGroupId(0),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

use super::NamespaceDurableSubscriptionKey;
use crate::interface::catalog::id::object::DurableSubscriptionId;

#[test]
fn namespace_durable_subscription_key_encode_decode() {
	let key = NamespaceDurableSubscriptionKey {
		namespace: NamespaceId(0xABCD),
		durable_subscription: DurableSubscriptionId(0x123456789ABCDEF0),
	};
	let encoded = key.encode();
	let decoded = NamespaceDurableSubscriptionKey::decode(&encoded).unwrap();
	assert_eq!(decoded.namespace, NamespaceId(0xABCD));
	assert_eq!(decoded.durable_subscription, DurableSubscriptionId(0x123456789ABCDEF0));
	assert_eq!(key, decoded);
}

#[test]
fn namespace_durable_subscription_key_order_preserving() {
	let key1 = NamespaceDurableSubscriptionKey {
		namespace: NamespaceId::SYSTEM,
		durable_subscription: DurableSubscriptionId(100),
	};
	let key2 = NamespaceDurableSubscriptionKey {
		namespace: NamespaceId::SYSTEM,
		durable_subscription: DurableSubscriptionId(200),
	};
	let key3 = NamespaceDurableSubscriptionKey {
		namespace: NamespaceId::DEFAULT,
		durable_subscription: DurableSubscriptionId(0),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

use super::NamespaceSourceKey;
use crate::interface::catalog::id::connector::SourceId;

#[test]
fn namespace_source_key_encode_decode() {
	let key = NamespaceSourceKey {
		namespace: NamespaceId(0xABCD),
		source: SourceId(0x123456789ABCDEF0),
	};
	let encoded = key.encode();
	let decoded = NamespaceSourceKey::decode(&encoded).unwrap();
	assert_eq!(decoded.namespace, NamespaceId(0xABCD));
	assert_eq!(decoded.source, SourceId(0x123456789ABCDEF0));
	assert_eq!(key, decoded);
}

#[test]
fn namespace_source_key_order_preserving() {
	let key1 = NamespaceSourceKey {
		namespace: NamespaceId::SYSTEM,
		source: SourceId(100),
	};
	let key2 = NamespaceSourceKey {
		namespace: NamespaceId::SYSTEM,
		source: SourceId(200),
	};
	let key3 = NamespaceSourceKey {
		namespace: NamespaceId::DEFAULT,
		source: SourceId(0),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

use reifydb_value::value::sumtype::SumTypeId;

use super::NamespaceSumTypeKey;

#[test]
fn namespace_sum_type_key_encode_decode() {
	let key = NamespaceSumTypeKey::new(NamespaceId(0xABCD), SumTypeId(0x123456789ABCDEF0));
	let encoded = key.encode();
	let decoded = NamespaceSumTypeKey::decode(&encoded).unwrap();
	assert_eq!(decoded.namespace, NamespaceId(0xABCD));
	assert_eq!(decoded.sumtype, SumTypeId(0x123456789ABCDEF0));
	assert_eq!(key, decoded);
}

#[test]
fn namespace_sum_type_key_order_preserving() {
	let key1 = NamespaceSumTypeKey::new(NamespaceId::SYSTEM, SumTypeId(100));
	let key2 = NamespaceSumTypeKey::new(NamespaceId::SYSTEM, SumTypeId(200));
	let key3 = NamespaceSumTypeKey::new(NamespaceId::DEFAULT, SumTypeId(0));

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

use super::NamespaceTableKey;
use crate::interface::catalog::id::object::TableId;

#[test]
fn namespace_table_key_encode_decode() {
	let key = NamespaceTableKey {
		namespace: NamespaceId(0xABCD),
		table: TableId::persistent(0x123456789ABCDEF0),
	};
	let encoded = key.encode();

	let expected: Vec<u8> = vec![
		0xFB, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32, 0x01, 0xED, 0xCB, 0xA9, 0x87, 0x65, 0x43, 0x21,
		0x0F,
	];

	assert_eq!(encoded.as_slice(), expected);

	let key = NamespaceTableKey::decode(&encoded).unwrap();
	assert_eq!(key.namespace, 0xABCD);
	assert_eq!(key.table, TableId::persistent(0x123456789ABCDEF0));
}

#[test]
fn namespace_table_key_order_preserving() {
	let key1 = NamespaceTableKey {
		namespace: NamespaceId::SYSTEM,
		table: TableId::persistent(100),
	};
	let key2 = NamespaceTableKey {
		namespace: NamespaceId::SYSTEM,
		table: TableId::persistent(200),
	};
	let key3 = NamespaceTableKey {
		namespace: NamespaceId::DEFAULT,
		table: TableId::persistent(0),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

use super::NamespaceViewKey;
use crate::interface::catalog::id::object::ViewId;

#[test]
fn namespace_view_key_encode_decode() {
	let key = NamespaceViewKey {
		namespace: NamespaceId(0xABCD),
		view: ViewId(0x123456789ABCDEF0),
	};
	let encoded = key.encode();

	let expected: Vec<u8> = vec![
		0xEE, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x54, 0x32, 0xED, 0xCB, 0xA9, 0x87, 0x65, 0x43, 0x21, 0x0F,
	];

	assert_eq!(encoded.as_slice(), expected);

	let key = NamespaceViewKey::decode(&encoded).unwrap();
	assert_eq!(key.namespace, 0xABCD);
	assert_eq!(key.view, 0x123456789ABCDEF0);
}

#[test]
fn namespace_view_key_order_preserving() {
	let key1 = NamespaceViewKey {
		namespace: NamespaceId::SYSTEM,
		view: ViewId(100),
	};
	let key2 = NamespaceViewKey {
		namespace: NamespaceId::SYSTEM,
		view: ViewId(200),
	};
	let key3 = NamespaceViewKey {
		namespace: NamespaceId::DEFAULT,
		view: ViewId(1),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();
	let encoded3 = key3.encode();

	assert!(encoded3 < encoded2, "ordering not preserved");
	assert!(encoded2 < encoded1, "ordering not preserved");
}

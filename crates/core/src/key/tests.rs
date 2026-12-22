// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{row_number::RowNumber, sumtype::SumTypeId};

use crate::{
	interface::catalog::{
		flow::OperatorId,
		id::{
			column::{ColumnId, ColumnPropertyId},
			index::{IndexId, SequenceId},
			object::{NamespaceId, RelationshipId, TableId},
		},
		object::ObjectId,
		storage::StorageId,
	},
	key::{
		catalog::{
			index::IndexKey,
			object::{ColumnPropertyKey, RelationshipKey, SumTypeKey, TableKey},
		},
		column::{ColumnKey, ColumnSequenceKey, ColumnsKey},
		namespace::{NamespaceKey, NamespaceSumTypeKey, NamespaceTableKey},
		operator::state::{KeyspaceId, OperatorStateKey, group::GroupId},
		row::{RowKey, meta::RowSequenceKey},
		series::SeriesRowKey,
		system::SystemSequenceKey,
	},
};

const DECLARED_KINDS: usize = 97;

#[test]
fn test_table_columns() {
	let key = ColumnsKey {
		column: ColumnId(42),
	};

	let encoded = key.encode();
	let decoded = ColumnsKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.column, 42);
}

#[test]
fn test_column() {
	let key = ColumnKey {
		object: ObjectId::table(TableId::persistent(1)),
		column: ColumnId(42),
	};

	let encoded = key.encode();
	let decoded = ColumnKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.object, ObjectId::table(TableId::persistent(1)));
	assert_eq!(decoded.column, 42);
}

#[test]
fn test_column_property() {
	let key = ColumnPropertyKey {
		column: ColumnId(42),
		property: ColumnPropertyId(999_999),
	};

	let encoded = key.encode();
	let decoded = ColumnPropertyKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.column, 42);
	assert_eq!(decoded.property, 999_999);
}

#[test]
fn test_namespace() {
	let key = NamespaceKey {
		namespace: NamespaceId(42),
	};

	let encoded = key.encode();
	let decoded = NamespaceKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.namespace, 42);
}

#[test]
fn test_namespace_table() {
	let key = NamespaceTableKey {
		namespace: NamespaceId(42),
		table: TableId::persistent(999_999),
	};

	let encoded = key.encode();
	let decoded = NamespaceTableKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.namespace, 42);
	assert_eq!(decoded.table, TableId::persistent(999_999));
}

#[test]
fn test_system_sequence() {
	let key = SystemSequenceKey {
		sequence: SequenceId(42),
	};

	let encoded = key.encode();
	let decoded = SystemSequenceKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.sequence, 42);
}

#[test]
fn test_table() {
	let key = TableKey {
		table: TableId::persistent(42),
	};

	let encoded = key.encode();
	let decoded = TableKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.table, TableId::persistent(42));
}

#[test]
fn test_index() {
	let key = IndexKey {
		object: ObjectId::table(TableId::persistent(42)),
		index: IndexId::primary(999_999),
	};

	let encoded = key.encode();
	let decoded = IndexKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.object, ObjectId::table(TableId::persistent(42)));
	assert_eq!(decoded.index, 999_999);
}

#[test]
fn test_row() {
	let key = RowKey {
		storage: StorageId::table(TableId::persistent(42)),
		row: RowNumber(999_999),
	};

	let encoded = key.encode();
	let decoded = RowKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.storage, StorageId::table(TableId::persistent(42)));
	assert_eq!(decoded.row, 999_999);
}

#[test]
fn test_row_sequence() {
	let key = RowSequenceKey {
		storage: StorageId::table(TableId::persistent(42)),
	};

	let encoded = key.encode();
	let decoded = RowSequenceKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.storage, StorageId::table(TableId::persistent(42)));
}

#[test]
fn test_row_sequence_view() {
	let key = RowSequenceKey {
		storage: StorageId::view(42),
	};

	let encoded = key.encode();
	let decoded = RowSequenceKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.storage, StorageId::view(42));
}

#[test]
fn test_series_row_does_not_dispatch_to_the_row_decoder() {
	let key = SeriesRowKey {
		storage: StorageId::series(SeriesId::persistent(42)),
		variant_tag: None,
		key: 1_706_745_600_000,
		sequence: 3,
	};

	let encoded = key.encode();
	let decoded = SeriesRowKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.storage, StorageId::series(SeriesId::persistent(42)));
	assert_eq!(decoded.variant_tag, None);
	assert_eq!(decoded.key, 1_706_745_600_000);
	assert_eq!(decoded.sequence, 3);

	assert!(RowKey::decode(&encoded).is_none(), "the row decoder must reject the series layout outright");
}

#[test]
fn test_series_row_and_row_keyspaces_do_not_overlap() {
	let series = SeriesRowKey {
		storage: StorageId::series(SeriesId::persistent(1)),
		variant_tag: Some(2),
		key: 7,
		sequence: 9,
	}
	.encode();
	let row = RowKey {
		storage: StorageId::table(TableId::persistent(1)),
		row: RowNumber(7),
	}
	.encode();

	assert_ne!(series.as_slice()[0], row.as_slice()[0]);
	assert!(SeriesRowKey::decode(&row).is_none());
}

#[test]
fn test_column_sequence() {
	let key = ColumnSequenceKey {
		object: ObjectId::table(TableId::persistent(42)),
		column: ColumnId(123),
	};

	let encoded = key.encode();
	let decoded = ColumnSequenceKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.object, ObjectId::table(TableId::persistent(42)));
	assert_eq!(decoded.column, 123);
}

#[test]
fn test_operator_state() {
	let key = OperatorStateKey {
		operator: OperatorId(0xCAFEBABE),
		group: GroupId::ROOT,
		keyspace: KeyspaceId::CUSTOM_UNMANAGED,
		suffix: vec![1, 2, 3],
	};

	let encoded = key.encode();
	let decoded = OperatorStateKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.operator, 0xCAFEBABE);
	assert_eq!(decoded.suffix, vec![1, 2, 3]);
}

#[test]
fn test_sumtype_key() {
	let key = SumTypeKey {
		sumtype: SumTypeId(42),
	};

	let encoded = key.encode();
	let decoded = SumTypeKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.sumtype, 42);
}

#[test]
fn test_relationship() {
	let key = RelationshipKey {
		relationship: RelationshipId(42),
	};

	let encoded = key.encode();
	let decoded = RelationshipKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.relationship, 42);
}

#[test]
fn test_namespace_sumtype_key() {
	let key = NamespaceSumTypeKey {
		namespace: NamespaceId(42),
		sumtype: SumTypeId(999_999),
	};

	let encoded = key.encode();
	let decoded = NamespaceSumTypeKey::decode(&encoded).expect("Failed to decode key");
	assert_eq!(decoded.namespace, 42);
	assert_eq!(decoded.sumtype, 999_999);
}

use reifydb_codec::{key::encoded::EncodedKey, row::shape::id::RowShapeId};
use reifydb_runtime::version_epoch::EpochSeconds;
use reifydb_value::{
	util::hash::xxh3_64,
	value::{datetime::DateTime, dictionary::DictionaryId, identity::IdentityId, partition::Partition},
};

use crate::{
	interface::catalog::{
		config::ConfigKey,
		flow::{FlowEdgeId, FlowId},
		id::{
			buffer::{QueueId, RingBufferId, SeriesId},
			column::ColumnBlockId,
			connector::{BindingId, SinkId, SourceId},
			index::PrimaryKeyId,
			object::{DurableSubscriptionId, ViewId, WindowedViewGroupId},
			routine::{HandlerId, MigrationEventId, MigrationId, ProcedureId, TestId},
		},
	},
	key::{
		catalog::{
			dictionary::{DictionaryEntryIndexKey, DictionaryEntryKey, DictionaryKey},
			handler::{BindingKey, HandlerKey, TestKey, VariantHandlerKey},
			index::{IndexEntryKey, PrimaryKeyKey},
			object::{
				DurableSubscriptionKey, SinkKey, SourceKey, ViewKey, ViewQueueKey, ViewRingBufferKey,
				WindowedViewGroupKey,
			},
		},
		column::{ColumnBlockKey, SeriesColumnBlockKey},
		config::ConfigStorageKey,
		event_time_watermark::EventTimeWatermarkKey,
		flow::{FlowEdgeByFlowKey, FlowEdgeKey, FlowKey, FlowVersionKey},
		identity::{
			AuthenticationKey, AuthenticationMethodKey, GrantedRoleKey, IdentityAttributeKey,
			IdentityAttributeValueKey, IdentityKey, PolicyKey, PolicyOpKey, RoleKey, TokenByValueKey,
			TokenKey,
		},
		namespace::{
			NamespaceBindingKey, NamespaceDictionaryKey, NamespaceDurableSubscriptionKey, NamespaceFlowKey,
			NamespaceHandlerKey, NamespaceProcedureKey, NamespaceQueueKey, NamespaceRingBufferKey,
			NamespaceSeriesKey, NamespaceSinkKey, NamespaceSourceKey, NamespaceTestKey, NamespaceViewKey,
			NamespaceWindowedViewGroupKey,
		},
		operator::key::{OperatorByFlowKey, OperatorKey},
		output_watermark::OutputWatermarkKey,
		partition::PartitionKey,
		procedure::{ProcedureKey, ProcedureParamKey},
		queue::{
			QueueAttemptKey, QueueDeduplicationKey, QueueDueKey, QueueItemStateKey, QueueKey,
			QueueKeyActiveKey, QueuePartitionKey,
		},
		ringbuffer::{
			RingBufferEvictionKey, RingBufferKey, RingBufferMetadataKey, SeriesEvictionKey,
			TableEvictionKey, ViewEvictionKey,
		},
		row::{
			meta::{RowSettingsKey, RowShapeFieldKey, RowShapeKey},
			partitioned::PartitionedRowKey,
			sorted::{PartitionedSortedViewRowKey, SortedViewRowKey},
		},
		series::{SeriesKey, SeriesPartitionMetadataKey, partitioned::PartitionedSeriesRowKey},
		system::{MigrationEventKey, MigrationKey, SystemVersion, SystemVersionKey, VersionEpochKey},
		tag::KeyTag,
	},
	value::index::encoded::EncodedIndexKey,
};

fn representative(kind: KeyTag) -> EncodedKey {
	match kind {
		KeyTag::Namespace => NamespaceKey {
			namespace: NamespaceId(1),
		}
		.encode(),
		KeyTag::Table => TableKey {
			table: TableId::persistent(1),
		}
		.encode(),
		KeyTag::Row => RowKey {
			storage: StorageId::table(TableId::persistent(1)),
			row: RowNumber(1),
		}
		.encode(),
		KeyTag::NamespaceTable => NamespaceTableKey {
			namespace: NamespaceId(1),
			table: TableId::persistent(1),
		}
		.encode(),
		KeyTag::SystemSequence => SystemSequenceKey {
			sequence: SequenceId(1),
		}
		.encode(),
		KeyTag::Columns => ColumnsKey {
			column: ColumnId(1),
		}
		.encode(),
		KeyTag::Column => ColumnKey {
			object: ObjectId::table(TableId::persistent(1)),
			column: ColumnId(1),
		}
		.encode(),
		KeyTag::RowSequence => RowSequenceKey {
			storage: StorageId::table(TableId::persistent(1)),
		}
		.encode(),
		KeyTag::ColumnProperty => ColumnPropertyKey {
			column: ColumnId(1),
			property: ColumnPropertyId(1),
		}
		.encode(),
		KeyTag::SystemVersion => SystemVersionKey {
			version: SystemVersion::Storage,
		}
		.encode(),
		KeyTag::Index => IndexKey {
			object: ObjectId::table(TableId::persistent(1)),
			index: IndexId::primary(PrimaryKeyId(1)),
		}
		.encode(),
		KeyTag::IndexEntry => IndexEntryKey {
			object: ObjectId::table(TableId::persistent(1)),
			index: IndexId::primary(PrimaryKeyId(1)),
			key: EncodedIndexKey::new([0x01]),
		}
		.encode(),
		KeyTag::ColumnSequence => ColumnSequenceKey {
			object: ObjectId::table(TableId::persistent(1)),
			column: ColumnId(1),
		}
		.encode(),
		KeyTag::View => ViewKey {
			view: ViewId(1),
		}
		.encode(),
		KeyTag::ViewRingBuffer => ViewRingBufferKey {
			view: ViewId(1),
		}
		.encode(),
		KeyTag::ViewQueue => ViewQueueKey {
			view: ViewId(1),
		}
		.encode(),
		KeyTag::NamespaceView => NamespaceViewKey {
			namespace: NamespaceId(1),
			view: ViewId(1),
		}
		.encode(),
		KeyTag::PrimaryKey => PrimaryKeyKey {
			primary_key: PrimaryKeyId(1),
		}
		.encode(),
		KeyTag::OperatorState => OperatorStateKey {
			operator: OperatorId(1),
			group: GroupId::ROOT,
			keyspace: KeyspaceId::CUSTOM_UNMANAGED,
			suffix: vec![1],
		}
		.encode(),
		KeyTag::RingBuffer => RingBufferKey {
			ringbuffer: RingBufferId::persistent(1),
		}
		.encode(),
		KeyTag::NamespaceRingBuffer => NamespaceRingBufferKey {
			namespace: NamespaceId(1),
			ringbuffer: RingBufferId::persistent(1),
		}
		.encode(),
		KeyTag::RingBufferMetadata => {
			RingBufferMetadataKey::of(StorageId::ringbuffer(RingBufferId::persistent(1)), None).encode()
		}
		KeyTag::Flow => FlowKey {
			flow: FlowId(1),
		}
		.encode(),
		KeyTag::NamespaceFlow => NamespaceFlowKey {
			namespace: NamespaceId(1),
			flow: FlowId(1),
		}
		.encode(),
		KeyTag::Operator => OperatorKey {
			operator: OperatorId(1),
		}
		.encode(),
		KeyTag::OperatorByFlow => OperatorByFlowKey {
			flow: FlowId(1),
			operator: OperatorId(1),
		}
		.encode(),
		KeyTag::FlowEdge => FlowEdgeKey {
			edge: FlowEdgeId(1),
		}
		.encode(),
		KeyTag::FlowEdgeByFlow => FlowEdgeByFlowKey {
			flow: FlowId(1),
			edge: FlowEdgeId(1),
		}
		.encode(),
		KeyTag::OutputWatermark => OutputWatermarkKey {
			object: ObjectId::table(TableId::persistent(1)),
		}
		.encode(),
		KeyTag::Dictionary => DictionaryKey {
			dictionary: DictionaryId(1),
		}
		.encode(),
		KeyTag::DictionaryEntry => DictionaryEntryKey {
			dictionary: DictionaryId(1),
			hash: [0u8; 16],
		}
		.encode(),
		KeyTag::DictionaryEntryIndex => DictionaryEntryIndexKey {
			dictionary: DictionaryId(1),
			id: 1,
		}
		.encode(),
		KeyTag::NamespaceDictionary => NamespaceDictionaryKey {
			namespace: NamespaceId(1),
			dictionary: DictionaryId(1),
		}
		.encode(),
		KeyTag::FlowVersion => FlowVersionKey {
			flow: FlowId(1),
		}
		.encode(),
		KeyTag::RowShape => RowShapeKey {
			id: RowShapeId(1),
		}
		.encode(),
		KeyTag::RowShapeField => RowShapeFieldKey {
			shape_id: RowShapeId(1),
			field_index: 0,
		}
		.encode(),
		KeyTag::SumType => SumTypeKey {
			sumtype: SumTypeId(1),
		}
		.encode(),
		KeyTag::NamespaceSumType => NamespaceSumTypeKey {
			namespace: NamespaceId(1),
			sumtype: SumTypeId(1),
		}
		.encode(),
		KeyTag::Handler => HandlerKey {
			handler: HandlerId(1),
		}
		.encode(),
		KeyTag::NamespaceHandler => NamespaceHandlerKey {
			namespace: NamespaceId(1),
			handler: HandlerId(1),
		}
		.encode(),
		KeyTag::VariantHandler => VariantHandlerKey {
			namespace: NamespaceId(1),
			sumtype: SumTypeId(1),
			variant_tag: 0,
			handler: HandlerId(1),
		}
		.encode(),
		KeyTag::Series => SeriesKey {
			series: SeriesId::persistent(1),
		}
		.encode(),
		KeyTag::NamespaceSeries => NamespaceSeriesKey {
			namespace: NamespaceId(1),
			series: SeriesId::persistent(1),
		}
		.encode(),
		KeyTag::Identity => IdentityKey {
			identity: IdentityId::root(),
		}
		.encode(),
		KeyTag::Role => RoleKey {
			role: 1,
		}
		.encode(),
		KeyTag::GrantedRole => GrantedRoleKey {
			identity: IdentityId::root(),
			role: 1,
		}
		.encode(),
		KeyTag::Policy => PolicyKey {
			policy: 1,
		}
		.encode(),
		KeyTag::PolicyOp => PolicyOpKey {
			policy: 1,
			op_index: 0,
		}
		.encode(),
		KeyTag::Migration => MigrationKey {
			migration: MigrationId(1),
		}
		.encode(),
		KeyTag::MigrationEvent => MigrationEventKey {
			event: MigrationEventId(1),
		}
		.encode(),
		KeyTag::Authentication => AuthenticationKey {
			authentication: 1,
		}
		.encode(),
		KeyTag::AuthenticationMethod => AuthenticationMethodKey {
			method: 1,
		}
		.encode(),
		KeyTag::ConfigStorage => ConfigStorageKey {
			key: ConfigKey::OracleWindowSize,
		}
		.encode(),
		KeyTag::Token => TokenKey {
			token: 1,
		}
		.encode(),
		KeyTag::Test => TestKey {
			test: TestId(1),
		}
		.encode(),
		KeyTag::NamespaceTest => NamespaceTestKey {
			namespace: NamespaceId(1),
			test: TestId(1),
		}
		.encode(),
		KeyTag::EventTimeWatermark => EventTimeWatermarkKey {
			object: ObjectId::table(TableId::persistent(1)),
		}
		.encode(),
		KeyTag::TokenByValue => TokenByValueKey {
			hash: vec![0xAB; 32],
		}
		.encode(),
		KeyTag::Source => SourceKey {
			source: SourceId(1),
		}
		.encode(),
		KeyTag::NamespaceSource => NamespaceSourceKey {
			namespace: NamespaceId(1),
			source: SourceId(1),
		}
		.encode(),
		KeyTag::Sink => SinkKey {
			sink: SinkId(1),
		}
		.encode(),
		KeyTag::NamespaceSink => NamespaceSinkKey {
			namespace: NamespaceId(1),
			sink: SinkId(1),
		}
		.encode(),
		KeyTag::WindowedViewGroup => WindowedViewGroupKey {
			windowed_view_group: WindowedViewGroupId(1),
		}
		.encode(),
		KeyTag::NamespaceWindowedViewGroup => NamespaceWindowedViewGroupKey {
			namespace: NamespaceId(1),
			windowed_view_group: WindowedViewGroupId(1),
		}
		.encode(),
		KeyTag::DurableSubscription => DurableSubscriptionKey {
			durable_subscription: DurableSubscriptionId(1),
		}
		.encode(),
		KeyTag::NamespaceDurableSubscription => NamespaceDurableSubscriptionKey {
			namespace: NamespaceId(1),
			durable_subscription: DurableSubscriptionId(1),
		}
		.encode(),
		KeyTag::RowSettings => RowSettingsKey {
			storage: StorageId::table(TableId::persistent(1)),
		}
		.encode(),
		KeyTag::Procedure => ProcedureKey {
			procedure: ProcedureId::from_raw(1),
		}
		.encode(),
		KeyTag::NamespaceProcedure => NamespaceProcedureKey {
			namespace: NamespaceId(1),
			procedure: ProcedureId::from_raw(1),
		}
		.encode(),
		KeyTag::ProcedureParam => ProcedureParamKey {
			procedure: ProcedureId::from_raw(1),
			param_index: 0,
		}
		.encode(),
		KeyTag::Binding => BindingKey {
			binding: BindingId(1),
		}
		.encode(),
		KeyTag::NamespaceBinding => NamespaceBindingKey {
			namespace: NamespaceId(1),
			binding: BindingId(1),
		}
		.encode(),
		KeyTag::ColumnBlock => ColumnBlockKey {
			block: ColumnBlockId(1),
		}
		.encode(),
		KeyTag::SeriesColumnBlock => SeriesColumnBlockKey {
			series: SeriesId::persistent(1),
			partition: Partition::from_encoded(&[1]),
			block: ColumnBlockId(1),
		}
		.encode(),
		KeyTag::VersionEpoch => VersionEpochKey {
			bucket: EpochSeconds::new(1),
		}
		.encode(),
		KeyTag::IdentityAttribute => IdentityAttributeKey {
			attribute: 1,
		}
		.encode(),
		KeyTag::IdentityAttributeValue => IdentityAttributeValueKey {
			identity: IdentityId::root(),
			attribute: 1,
		}
		.encode(),
		KeyTag::PartitionedRow => PartitionedRowKey {
			storage: StorageId::table(TableId::persistent(1)),
			partition: Partition::from_encoded(&[1]),
			row: RowNumber(1),
		}
		.encode(),
		KeyTag::Partition => PartitionKey {
			object: ObjectId::table(TableId::persistent(1)),
			partition: Partition::from_encoded(&[1]),
		}
		.encode(),
		KeyTag::Queue => QueueKey {
			queue: QueueId(1),
		}
		.encode(),
		KeyTag::NamespaceQueue => NamespaceQueueKey {
			namespace: NamespaceId(1),
			queue: QueueId(1),
		}
		.encode(),
		KeyTag::QueueDeduplication => QueueDeduplicationKey::new(QueueId(1), b"probe").encode(),
		KeyTag::Relationship => RelationshipKey {
			relationship: RelationshipId(1),
		}
		.encode(),
		KeyTag::SeriesRow => SeriesRowKey {
			storage: StorageId::series(SeriesId::persistent(1)),
			variant_tag: None,
			key: 1,
			sequence: 1,
		}
		.encode(),
		KeyTag::PartitionedSeriesRow => PartitionedSeriesRowKey {
			storage: StorageId::series(SeriesId::persistent(1)),
			partition: Partition::from_encoded(&[1]),
			variant_tag: None,
			key: 1,
			sequence: 1,
		}
		.encode(),
		KeyTag::QueuePartition => QueuePartitionKey {
			queue: QueueId(1),
			spread: xxh3_64(&[0]).0,
			partition: Partition::from_encoded(&[0]),
		}
		.encode(),
		KeyTag::QueueItemState => QueueItemStateKey {
			queue: QueueId(1),
			partition: Partition::from_encoded(&[0]),
			row: RowNumber(1),
		}
		.encode(),
		KeyTag::QueueDue => QueueDueKey {
			queue: QueueId(1),
			partition: Partition::from_encoded(&[0]),
			due: DateTime::from_order(1),
			row: RowNumber(1),
		}
		.encode(),
		KeyTag::QueueAttempt => QueueAttemptKey {
			queue: QueueId(1),
			row: RowNumber(1),
			attempt: 0,
		}
		.encode(),
		KeyTag::QueueKeyActive => QueueKeyActiveKey {
			queue: QueueId(1),
			partition: Partition::from_encoded(&[0]),
			key_hash: 1,
			row: RowNumber(1),
		}
		.encode(),
		KeyTag::SortedViewRow => SortedViewRowKey::storage_start(StorageId::view(ViewId(1))),
		KeyTag::SeriesPartitionMetadata => SeriesPartitionMetadataKey {
			storage: StorageId::series(SeriesId::persistent(1)),
			partition: Partition::from_encoded(&[1]),
		}
		.encode(),
		KeyTag::PartitionedSortedViewRow => {
			PartitionedSortedViewRowKey::storage_start(StorageId::view(ViewId(1)))
		}
		KeyTag::RingBufferEviction => RingBufferEvictionKey::encoded(RingBufferId::persistent(1)),
		KeyTag::ViewEviction => ViewEvictionKey::encoded(ViewId(1)),
		KeyTag::TableEviction => TableEvictionKey::encoded(TableId::persistent(1)),
		KeyTag::SeriesEviction => SeriesEvictionKey::encoded(SeriesId::persistent(1)),
	}
}

fn all_kinds() -> Vec<KeyTag> {
	(0x00u8..=0xFF).filter_map(|byte| KeyTag::try_from(byte).ok()).collect()
}

#[test]
fn every_declared_kind_is_reachable_from_a_byte() {
	let kinds = all_kinds();
	assert_eq!(
		kinds.len(),
		DECLARED_KINDS,
		"KeyTag::try_from accepts {} discriminants but {DECLARED_KINDS} are declared; add the new \
		 variant to try_from and bump DECLARED_KINDS",
		kinds.len()
	);
}

#[test]
fn each_representative_opens_with_its_own_inverted_kind_byte() {
	for kind in all_kinds() {
		let encoded = representative(kind);
		assert_eq!(
			encoded.as_slice().first().copied(),
			Some(!(kind as u8)),
			"{kind:?} must encode its kind byte inverted"
		);
	}
}

#[test]
fn encoded_keys_sort_descending_by_kind_discriminant() {
	let kinds = all_kinds();

	let mut encoded: Vec<(KeyTag, Vec<u8>)> =
		kinds.iter().map(|kind| (*kind, representative(*kind).as_slice().to_vec())).collect();
	encoded.sort_by(|left, right| left.1.cmp(&right.1));

	let sorted: Vec<u8> = encoded.iter().map(|(kind, _)| *kind as u8).collect();

	let mut expected: Vec<u8> = kinds.iter().map(|kind| *kind as u8).collect();
	expected.sort_unstable();
	expected.reverse();

	assert_eq!(
		sorted, expected,
		"encoded keys must sort descending by KeyTag discriminant, highest discriminant first"
	);
}

#[test]
fn a_higher_kind_discriminant_sorts_strictly_before_a_lower_one() {
	let kinds = all_kinds();

	for pair in kinds.windows(2) {
		let lower = representative(pair[0]);
		let higher = representative(pair[1]);
		assert!(
			higher.as_slice() < lower.as_slice(),
			"{:?} (0x{:02X}) must sort before {:?} (0x{:02X}) in byte order",
			pair[1],
			pair[1] as u8,
			pair[0],
			pair[0] as u8
		);
	}
}

#[test]
fn row_sorts_before_table_because_the_kind_byte_is_inverted() {
	let row = representative(KeyTag::Row);
	let table = representative(KeyTag::Table);

	assert!(KeyTag::Row as u8 > KeyTag::Table as u8);
	assert!(row.as_slice() < table.as_slice(), "Row must sort before Table despite its larger discriminant");
}

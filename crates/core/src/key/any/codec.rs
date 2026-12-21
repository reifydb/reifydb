// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;

use crate::{
	interface::catalog::storage::StorageId,
	key::{
		any::TaggedKey,
		catalog::{
			dictionary::{DictionaryEntryIndexKey, DictionaryEntryKey, DictionaryKey},
			handler::{BindingKey, HandlerKey, TestKey, VariantHandlerKey},
			index::{IndexEntryKey, IndexKey, PrimaryKeyKey},
			object::{
				ColumnPropertyKey, DurableSubscriptionKey, RelationshipKey, SinkKey, SourceKey,
				SumTypeKey, TableKey, ViewKey, ViewQueueKey, ViewRingBufferKey, WindowedViewGroupKey,
			},
		},
		column::{ColumnBlockKey, ColumnKey, ColumnSequenceKey, ColumnsKey, SeriesColumnBlockKey},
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
			NamespaceHandlerKey, NamespaceKey, NamespaceProcedureKey, NamespaceQueueKey,
			NamespaceRingBufferKey, NamespaceSeriesKey, NamespaceSinkKey, NamespaceSourceKey,
			NamespaceSumTypeKey, NamespaceTableKey, NamespaceTestKey, NamespaceViewKey,
			NamespaceWindowedViewGroupKey,
		},
		operator::{
			key::{OperatorByFlowKey, OperatorKey},
			state::OperatorStateKey,
		},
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
			RowKey,
			meta::{RowSequenceKey, RowSettingsKey, RowShapeFieldKey, RowShapeFingerprintKey, RowShapeKey},
			partitioned::PartitionedRowKey,
			sorted::{PartitionedSortedViewRowKey, SortedViewRowKey},
		},
		series::{SeriesKey, SeriesPartitionMetadataKey, SeriesRowKey, partitioned::PartitionedSeriesRowKey},
		system::{MigrationEventKey, MigrationKey, SystemSequenceKey, SystemVersionKey, VersionEpochKey},
		tag::KeyTag,
	},
};
impl TaggedKey {
	pub fn kind(&self) -> KeyTag {
		match self {
			TaggedKey::Namespace(_) => KeyTag::Namespace,
			TaggedKey::Table(_) => KeyTag::Table,
			TaggedKey::Row(_) => KeyTag::Row,
			TaggedKey::NamespaceTable(_) => KeyTag::NamespaceTable,
			TaggedKey::SystemSequence(_) => KeyTag::SystemSequence,
			TaggedKey::Columns(_) => KeyTag::Columns,
			TaggedKey::Column(_) => KeyTag::Column,
			TaggedKey::RowSequence(_) => KeyTag::RowSequence,
			TaggedKey::ColumnProperty(_) => KeyTag::ColumnProperty,
			TaggedKey::SystemVersion(_) => KeyTag::SystemVersion,
			TaggedKey::Index(_) => KeyTag::Index,
			TaggedKey::IndexEntry(_) => KeyTag::IndexEntry,
			TaggedKey::ColumnSequence(_) => KeyTag::ColumnSequence,
			TaggedKey::View(_) => KeyTag::View,
			TaggedKey::ViewRingBuffer(_) => KeyTag::ViewRingBuffer,
			TaggedKey::ViewQueue(_) => KeyTag::ViewQueue,
			TaggedKey::NamespaceView(_) => KeyTag::NamespaceView,
			TaggedKey::PrimaryKey(_) => KeyTag::PrimaryKey,
			TaggedKey::OperatorState(_) => KeyTag::OperatorState,
			TaggedKey::RingBuffer(_) => KeyTag::RingBuffer,
			TaggedKey::NamespaceRingBuffer(_) => KeyTag::NamespaceRingBuffer,
			TaggedKey::RingBufferMetadata(_) => KeyTag::RingBufferMetadata,
			TaggedKey::Flow(_) => KeyTag::Flow,
			TaggedKey::NamespaceFlow(_) => KeyTag::NamespaceFlow,
			TaggedKey::Operator(_) => KeyTag::Operator,
			TaggedKey::OperatorByFlow(_) => KeyTag::OperatorByFlow,
			TaggedKey::FlowEdge(_) => KeyTag::FlowEdge,
			TaggedKey::FlowEdgeByFlow(_) => KeyTag::FlowEdgeByFlow,
			TaggedKey::OutputWatermark(_) => KeyTag::OutputWatermark,
			TaggedKey::EventTimeWatermark(_) => KeyTag::EventTimeWatermark,
			TaggedKey::Dictionary(_) => KeyTag::Dictionary,
			TaggedKey::DictionaryEntry(_) => KeyTag::DictionaryEntry,
			TaggedKey::DictionaryEntryIndex(_) => KeyTag::DictionaryEntryIndex,
			TaggedKey::NamespaceDictionary(_) => KeyTag::NamespaceDictionary,
			TaggedKey::FlowVersion(_) => KeyTag::FlowVersion,
			TaggedKey::RowShape(_) => KeyTag::RowShape,
			TaggedKey::RowShapeField(_) => KeyTag::RowShapeField,
			TaggedKey::RowShapeFingerprint(_) => KeyTag::RowShapeFingerprint,
			TaggedKey::SumType(_) => KeyTag::SumType,
			TaggedKey::NamespaceSumType(_) => KeyTag::NamespaceSumType,
			TaggedKey::Handler(_) => KeyTag::Handler,
			TaggedKey::NamespaceHandler(_) => KeyTag::NamespaceHandler,
			TaggedKey::VariantHandler(_) => KeyTag::VariantHandler,
			TaggedKey::Series(_) => KeyTag::Series,
			TaggedKey::NamespaceSeries(_) => KeyTag::NamespaceSeries,
			TaggedKey::SeriesPartitionMetadata(_) => KeyTag::SeriesPartitionMetadata,
			TaggedKey::RingBufferEviction(_) => KeyTag::RingBufferEviction,
			TaggedKey::ViewEviction(_) => KeyTag::ViewEviction,
			TaggedKey::TableEviction(_) => KeyTag::TableEviction,
			TaggedKey::SeriesEviction(_) => KeyTag::SeriesEviction,
			TaggedKey::Identity(_) => KeyTag::Identity,
			TaggedKey::Role(_) => KeyTag::Role,
			TaggedKey::GrantedRole(_) => KeyTag::GrantedRole,
			TaggedKey::Policy(_) => KeyTag::Policy,
			TaggedKey::PolicyOp(_) => KeyTag::PolicyOp,
			TaggedKey::Migration(_) => KeyTag::Migration,
			TaggedKey::MigrationEvent(_) => KeyTag::MigrationEvent,
			TaggedKey::Authentication(_) => KeyTag::Authentication,
			TaggedKey::AuthenticationMethod(_) => KeyTag::AuthenticationMethod,
			TaggedKey::ConfigStorage(_) => KeyTag::ConfigStorage,
			TaggedKey::Token(_) => KeyTag::Token,
			TaggedKey::TokenByValue(_) => KeyTag::TokenByValue,
			TaggedKey::Test(_) => KeyTag::Test,
			TaggedKey::NamespaceTest(_) => KeyTag::NamespaceTest,
			TaggedKey::Source(_) => KeyTag::Source,
			TaggedKey::NamespaceSource(_) => KeyTag::NamespaceSource,
			TaggedKey::Sink(_) => KeyTag::Sink,
			TaggedKey::NamespaceSink(_) => KeyTag::NamespaceSink,
			TaggedKey::WindowedViewGroup(_) => KeyTag::WindowedViewGroup,
			TaggedKey::NamespaceWindowedViewGroup(_) => KeyTag::NamespaceWindowedViewGroup,
			TaggedKey::DurableSubscription(_) => KeyTag::DurableSubscription,
			TaggedKey::NamespaceDurableSubscription(_) => KeyTag::NamespaceDurableSubscription,
			TaggedKey::RowSettings(_) => KeyTag::RowSettings,
			TaggedKey::Procedure(_) => KeyTag::Procedure,
			TaggedKey::NamespaceProcedure(_) => KeyTag::NamespaceProcedure,
			TaggedKey::ProcedureParam(_) => KeyTag::ProcedureParam,
			TaggedKey::Binding(_) => KeyTag::Binding,
			TaggedKey::NamespaceBinding(_) => KeyTag::NamespaceBinding,
			TaggedKey::ColumnBlock(_) => KeyTag::ColumnBlock,
			TaggedKey::SeriesColumnBlock(_) => KeyTag::SeriesColumnBlock,
			TaggedKey::VersionEpoch(_) => KeyTag::VersionEpoch,
			TaggedKey::IdentityAttribute(_) => KeyTag::IdentityAttribute,
			TaggedKey::IdentityAttributeValue(_) => KeyTag::IdentityAttributeValue,
			TaggedKey::PartitionedRow(_) => KeyTag::PartitionedRow,
			TaggedKey::Partition(_) => KeyTag::Partition,
			TaggedKey::Queue(_) => KeyTag::Queue,
			TaggedKey::NamespaceQueue(_) => KeyTag::NamespaceQueue,
			TaggedKey::QueueDeduplication(_) => KeyTag::QueueDeduplication,
			TaggedKey::Relationship(_) => KeyTag::Relationship,
			TaggedKey::SeriesRow(_) => KeyTag::SeriesRow,
			TaggedKey::PartitionedSeriesRow(_) => KeyTag::PartitionedSeriesRow,
			TaggedKey::QueuePartition(_) => KeyTag::QueuePartition,
			TaggedKey::QueueItemState(_) => KeyTag::QueueItemState,
			TaggedKey::QueueDue(_) => KeyTag::QueueDue,
			TaggedKey::QueueAttempt(_) => KeyTag::QueueAttempt,
			TaggedKey::QueueKeyActive(_) => KeyTag::QueueKeyActive,
			TaggedKey::SortedViewRow(_) => KeyTag::SortedViewRow,
			TaggedKey::PartitionedSortedViewRow(_) => KeyTag::PartitionedSortedViewRow,
		}
	}

	pub fn flow_storage(&self) -> Option<StorageId> {
		match self {
			TaggedKey::Row(key) => Some(key.storage),
			TaggedKey::PartitionedRow(key) => Some(key.storage),
			TaggedKey::SortedViewRow(key) => Some(key.storage),
			TaggedKey::PartitionedSortedViewRow(key) => Some(key.storage),
			TaggedKey::SeriesRow(key) => Some(key.storage),
			TaggedKey::PartitionedSeriesRow(key) => Some(key.storage),
			TaggedKey::RingBufferMetadata(key) => Some(key.storage),
			TaggedKey::SeriesPartitionMetadata(key) => Some(key.storage),
			TaggedKey::Partition(key) => StorageId::from_object(key.object),
			_ => None,
		}
	}

	pub fn encode(&self) -> EncodedKey {
		match self {
			TaggedKey::Namespace(key) => key.encode(),
			TaggedKey::Table(key) => key.encode(),
			TaggedKey::Row(key) => key.encode(),
			TaggedKey::NamespaceTable(key) => key.encode(),
			TaggedKey::SystemSequence(key) => key.encode(),
			TaggedKey::Columns(key) => key.encode(),
			TaggedKey::Column(key) => key.encode(),
			TaggedKey::RowSequence(key) => key.encode(),
			TaggedKey::ColumnProperty(key) => key.encode(),
			TaggedKey::SystemVersion(key) => key.encode(),
			TaggedKey::Index(key) => key.encode(),
			TaggedKey::IndexEntry(key) => key.encode(),
			TaggedKey::ColumnSequence(key) => key.encode(),
			TaggedKey::View(key) => key.encode(),
			TaggedKey::ViewRingBuffer(key) => key.encode(),
			TaggedKey::ViewQueue(key) => key.encode(),
			TaggedKey::NamespaceView(key) => key.encode(),
			TaggedKey::PrimaryKey(key) => key.encode(),
			TaggedKey::OperatorState(key) => key.encode(),
			TaggedKey::RingBuffer(key) => key.encode(),
			TaggedKey::NamespaceRingBuffer(key) => key.encode(),
			TaggedKey::RingBufferMetadata(key) => key.encode(),
			TaggedKey::Flow(key) => key.encode(),
			TaggedKey::NamespaceFlow(key) => key.encode(),
			TaggedKey::Operator(key) => key.encode(),
			TaggedKey::OperatorByFlow(key) => key.encode(),
			TaggedKey::FlowEdge(key) => key.encode(),
			TaggedKey::FlowEdgeByFlow(key) => key.encode(),
			TaggedKey::OutputWatermark(key) => key.encode(),
			TaggedKey::EventTimeWatermark(key) => key.encode(),
			TaggedKey::Dictionary(key) => key.encode(),
			TaggedKey::DictionaryEntry(key) => key.encode(),
			TaggedKey::DictionaryEntryIndex(key) => key.encode(),
			TaggedKey::NamespaceDictionary(key) => key.encode(),
			TaggedKey::FlowVersion(key) => key.encode(),
			TaggedKey::RowShape(key) => key.encode(),
			TaggedKey::RowShapeField(key) => key.encode(),
			TaggedKey::RowShapeFingerprint(key) => key.encode(),
			TaggedKey::SumType(key) => key.encode(),
			TaggedKey::NamespaceSumType(key) => key.encode(),
			TaggedKey::Handler(key) => key.encode(),
			TaggedKey::NamespaceHandler(key) => key.encode(),
			TaggedKey::VariantHandler(key) => key.encode(),
			TaggedKey::Series(key) => key.encode(),
			TaggedKey::NamespaceSeries(key) => key.encode(),
			TaggedKey::SeriesPartitionMetadata(key) => key.encode(),
			TaggedKey::RingBufferEviction(key) => key.encode(),
			TaggedKey::ViewEviction(key) => key.encode(),
			TaggedKey::TableEviction(key) => key.encode(),
			TaggedKey::SeriesEviction(key) => key.encode(),
			TaggedKey::Identity(key) => key.encode(),
			TaggedKey::Role(key) => key.encode(),
			TaggedKey::GrantedRole(key) => key.encode(),
			TaggedKey::Policy(key) => key.encode(),
			TaggedKey::PolicyOp(key) => key.encode(),
			TaggedKey::Migration(key) => key.encode(),
			TaggedKey::MigrationEvent(key) => key.encode(),
			TaggedKey::Authentication(key) => key.encode(),
			TaggedKey::AuthenticationMethod(key) => key.encode(),
			TaggedKey::ConfigStorage(key) => key.encode(),
			TaggedKey::Token(key) => key.encode(),
			TaggedKey::TokenByValue(key) => key.encode(),
			TaggedKey::Test(key) => key.encode(),
			TaggedKey::NamespaceTest(key) => key.encode(),
			TaggedKey::Source(key) => key.encode(),
			TaggedKey::NamespaceSource(key) => key.encode(),
			TaggedKey::Sink(key) => key.encode(),
			TaggedKey::NamespaceSink(key) => key.encode(),
			TaggedKey::WindowedViewGroup(key) => key.encode(),
			TaggedKey::NamespaceWindowedViewGroup(key) => key.encode(),
			TaggedKey::DurableSubscription(key) => key.encode(),
			TaggedKey::NamespaceDurableSubscription(key) => key.encode(),
			TaggedKey::RowSettings(key) => key.encode(),
			TaggedKey::Procedure(key) => key.encode(),
			TaggedKey::NamespaceProcedure(key) => key.encode(),
			TaggedKey::ProcedureParam(key) => key.encode(),
			TaggedKey::Binding(key) => key.encode(),
			TaggedKey::NamespaceBinding(key) => key.encode(),
			TaggedKey::ColumnBlock(key) => key.encode(),
			TaggedKey::SeriesColumnBlock(key) => key.encode(),
			TaggedKey::VersionEpoch(key) => key.encode(),
			TaggedKey::IdentityAttribute(key) => key.encode(),
			TaggedKey::IdentityAttributeValue(key) => key.encode(),
			TaggedKey::PartitionedRow(key) => key.encode(),
			TaggedKey::Partition(key) => key.encode(),
			TaggedKey::Queue(key) => key.encode(),
			TaggedKey::NamespaceQueue(key) => key.encode(),
			TaggedKey::QueueDeduplication(key) => key.encode(),
			TaggedKey::Relationship(key) => key.encode(),
			TaggedKey::SeriesRow(key) => key.encode(),
			TaggedKey::PartitionedSeriesRow(key) => key.encode(),
			TaggedKey::QueuePartition(key) => key.encode(),
			TaggedKey::QueueItemState(key) => key.encode(),
			TaggedKey::QueueDue(key) => key.encode(),
			TaggedKey::QueueAttempt(key) => key.encode(),
			TaggedKey::QueueKeyActive(key) => key.encode(),
			TaggedKey::SortedViewRow(key) => key.encode(),
			TaggedKey::PartitionedSortedViewRow(key) => key.encode(),
		}
	}

	pub fn decode(key: &EncodedKey) -> Option<Self> {
		match KeyTag::of(key)? {
			KeyTag::Namespace => NamespaceKey::decode(key).map(TaggedKey::Namespace),
			KeyTag::Table => TableKey::decode(key).map(TaggedKey::Table),
			KeyTag::Row => RowKey::decode(key).map(TaggedKey::Row),
			KeyTag::NamespaceTable => NamespaceTableKey::decode(key).map(TaggedKey::NamespaceTable),
			KeyTag::SystemSequence => SystemSequenceKey::decode(key).map(TaggedKey::SystemSequence),
			KeyTag::Columns => ColumnsKey::decode(key).map(TaggedKey::Columns),
			KeyTag::Column => ColumnKey::decode(key).map(TaggedKey::Column),
			KeyTag::RowSequence => RowSequenceKey::decode(key).map(TaggedKey::RowSequence),
			KeyTag::ColumnProperty => ColumnPropertyKey::decode(key).map(TaggedKey::ColumnProperty),
			KeyTag::SystemVersion => SystemVersionKey::decode(key).map(TaggedKey::SystemVersion),
			KeyTag::Index => IndexKey::decode(key).map(TaggedKey::Index),
			KeyTag::IndexEntry => IndexEntryKey::decode(key).map(TaggedKey::IndexEntry),
			KeyTag::ColumnSequence => ColumnSequenceKey::decode(key).map(TaggedKey::ColumnSequence),
			KeyTag::View => ViewKey::decode(key).map(TaggedKey::View),
			KeyTag::ViewRingBuffer => ViewRingBufferKey::decode(key).map(TaggedKey::ViewRingBuffer),
			KeyTag::ViewQueue => ViewQueueKey::decode(key).map(TaggedKey::ViewQueue),
			KeyTag::NamespaceView => NamespaceViewKey::decode(key).map(TaggedKey::NamespaceView),
			KeyTag::PrimaryKey => PrimaryKeyKey::decode(key).map(TaggedKey::PrimaryKey),
			KeyTag::OperatorState => OperatorStateKey::decode(key).map(TaggedKey::OperatorState),
			KeyTag::RingBuffer => RingBufferKey::decode(key).map(TaggedKey::RingBuffer),
			KeyTag::NamespaceRingBuffer => {
				NamespaceRingBufferKey::decode(key).map(TaggedKey::NamespaceRingBuffer)
			}
			KeyTag::RingBufferMetadata => {
				RingBufferMetadataKey::decode(key).map(TaggedKey::RingBufferMetadata)
			}
			KeyTag::Flow => FlowKey::decode(key).map(TaggedKey::Flow),
			KeyTag::NamespaceFlow => NamespaceFlowKey::decode(key).map(TaggedKey::NamespaceFlow),
			KeyTag::Operator => OperatorKey::decode(key).map(TaggedKey::Operator),
			KeyTag::OperatorByFlow => OperatorByFlowKey::decode(key).map(TaggedKey::OperatorByFlow),
			KeyTag::FlowEdge => FlowEdgeKey::decode(key).map(TaggedKey::FlowEdge),
			KeyTag::FlowEdgeByFlow => FlowEdgeByFlowKey::decode(key).map(TaggedKey::FlowEdgeByFlow),
			KeyTag::OutputWatermark => OutputWatermarkKey::decode(key).map(TaggedKey::OutputWatermark),
			KeyTag::EventTimeWatermark => {
				EventTimeWatermarkKey::decode(key).map(TaggedKey::EventTimeWatermark)
			}
			KeyTag::Dictionary => DictionaryKey::decode(key).map(TaggedKey::Dictionary),
			KeyTag::DictionaryEntry => DictionaryEntryKey::decode(key).map(TaggedKey::DictionaryEntry),
			KeyTag::DictionaryEntryIndex => {
				DictionaryEntryIndexKey::decode(key).map(TaggedKey::DictionaryEntryIndex)
			}
			KeyTag::NamespaceDictionary => {
				NamespaceDictionaryKey::decode(key).map(TaggedKey::NamespaceDictionary)
			}
			KeyTag::FlowVersion => FlowVersionKey::decode(key).map(TaggedKey::FlowVersion),
			KeyTag::RowShape => RowShapeKey::decode(key).map(TaggedKey::RowShape),
			KeyTag::RowShapeField => RowShapeFieldKey::decode(key).map(TaggedKey::RowShapeField),
			KeyTag::RowShapeFingerprint => {
				RowShapeFingerprintKey::decode(key).map(TaggedKey::RowShapeFingerprint)
			}
			KeyTag::SumType => SumTypeKey::decode(key).map(TaggedKey::SumType),
			KeyTag::NamespaceSumType => NamespaceSumTypeKey::decode(key).map(TaggedKey::NamespaceSumType),
			KeyTag::Handler => HandlerKey::decode(key).map(TaggedKey::Handler),
			KeyTag::NamespaceHandler => NamespaceHandlerKey::decode(key).map(TaggedKey::NamespaceHandler),
			KeyTag::VariantHandler => VariantHandlerKey::decode(key).map(TaggedKey::VariantHandler),
			KeyTag::Series => SeriesKey::decode(key).map(TaggedKey::Series),
			KeyTag::NamespaceSeries => NamespaceSeriesKey::decode(key).map(TaggedKey::NamespaceSeries),
			KeyTag::SeriesPartitionMetadata => {
				SeriesPartitionMetadataKey::decode(key).map(TaggedKey::SeriesPartitionMetadata)
			}
			KeyTag::RingBufferEviction => {
				RingBufferEvictionKey::decode(key).map(TaggedKey::RingBufferEviction)
			}
			KeyTag::ViewEviction => ViewEvictionKey::decode(key).map(TaggedKey::ViewEviction),
			KeyTag::TableEviction => TableEvictionKey::decode(key).map(TaggedKey::TableEviction),
			KeyTag::SeriesEviction => SeriesEvictionKey::decode(key).map(TaggedKey::SeriesEviction),
			KeyTag::Identity => IdentityKey::decode(key).map(TaggedKey::Identity),
			KeyTag::Role => RoleKey::decode(key).map(TaggedKey::Role),
			KeyTag::GrantedRole => GrantedRoleKey::decode(key).map(TaggedKey::GrantedRole),
			KeyTag::Policy => PolicyKey::decode(key).map(TaggedKey::Policy),
			KeyTag::PolicyOp => PolicyOpKey::decode(key).map(TaggedKey::PolicyOp),
			KeyTag::Migration => MigrationKey::decode(key).map(TaggedKey::Migration),
			KeyTag::MigrationEvent => MigrationEventKey::decode(key).map(TaggedKey::MigrationEvent),
			KeyTag::Authentication => AuthenticationKey::decode(key).map(TaggedKey::Authentication),
			KeyTag::AuthenticationMethod => {
				AuthenticationMethodKey::decode(key).map(TaggedKey::AuthenticationMethod)
			}
			KeyTag::ConfigStorage => ConfigStorageKey::decode(key).map(TaggedKey::ConfigStorage),
			KeyTag::Token => TokenKey::decode(key).map(TaggedKey::Token),
			KeyTag::TokenByValue => TokenByValueKey::decode(key).map(TaggedKey::TokenByValue),
			KeyTag::Test => TestKey::decode(key).map(TaggedKey::Test),
			KeyTag::NamespaceTest => NamespaceTestKey::decode(key).map(TaggedKey::NamespaceTest),
			KeyTag::Source => SourceKey::decode(key).map(TaggedKey::Source),
			KeyTag::NamespaceSource => NamespaceSourceKey::decode(key).map(TaggedKey::NamespaceSource),
			KeyTag::Sink => SinkKey::decode(key).map(TaggedKey::Sink),
			KeyTag::NamespaceSink => NamespaceSinkKey::decode(key).map(TaggedKey::NamespaceSink),
			KeyTag::WindowedViewGroup => {
				WindowedViewGroupKey::decode(key).map(TaggedKey::WindowedViewGroup)
			}
			KeyTag::NamespaceWindowedViewGroup => {
				NamespaceWindowedViewGroupKey::decode(key).map(TaggedKey::NamespaceWindowedViewGroup)
			}
			KeyTag::DurableSubscription => {
				DurableSubscriptionKey::decode(key).map(TaggedKey::DurableSubscription)
			}
			KeyTag::NamespaceDurableSubscription => NamespaceDurableSubscriptionKey::decode(key)
				.map(TaggedKey::NamespaceDurableSubscription),
			KeyTag::RowSettings => RowSettingsKey::decode(key).map(TaggedKey::RowSettings),
			KeyTag::Procedure => ProcedureKey::decode(key).map(TaggedKey::Procedure),
			KeyTag::NamespaceProcedure => {
				NamespaceProcedureKey::decode(key).map(TaggedKey::NamespaceProcedure)
			}
			KeyTag::ProcedureParam => ProcedureParamKey::decode(key).map(TaggedKey::ProcedureParam),
			KeyTag::Binding => BindingKey::decode(key).map(TaggedKey::Binding),
			KeyTag::NamespaceBinding => NamespaceBindingKey::decode(key).map(TaggedKey::NamespaceBinding),
			KeyTag::ColumnBlock => ColumnBlockKey::decode(key).map(TaggedKey::ColumnBlock),
			KeyTag::SeriesColumnBlock => {
				SeriesColumnBlockKey::decode(key).map(TaggedKey::SeriesColumnBlock)
			}
			KeyTag::VersionEpoch => VersionEpochKey::decode(key).map(TaggedKey::VersionEpoch),
			KeyTag::IdentityAttribute => {
				IdentityAttributeKey::decode(key).map(TaggedKey::IdentityAttribute)
			}
			KeyTag::IdentityAttributeValue => {
				IdentityAttributeValueKey::decode(key).map(TaggedKey::IdentityAttributeValue)
			}
			KeyTag::PartitionedRow => PartitionedRowKey::decode(key).map(TaggedKey::PartitionedRow),
			KeyTag::Partition => PartitionKey::decode(key).map(TaggedKey::Partition),
			KeyTag::Queue => QueueKey::decode(key).map(TaggedKey::Queue),
			KeyTag::NamespaceQueue => NamespaceQueueKey::decode(key).map(TaggedKey::NamespaceQueue),
			KeyTag::QueueDeduplication => {
				QueueDeduplicationKey::decode(key).map(TaggedKey::QueueDeduplication)
			}
			KeyTag::Relationship => RelationshipKey::decode(key).map(TaggedKey::Relationship),
			KeyTag::SeriesRow => SeriesRowKey::decode(key).map(TaggedKey::SeriesRow),
			KeyTag::PartitionedSeriesRow => {
				PartitionedSeriesRowKey::decode(key).map(TaggedKey::PartitionedSeriesRow)
			}
			KeyTag::QueuePartition => QueuePartitionKey::decode(key).map(TaggedKey::QueuePartition),
			KeyTag::QueueItemState => QueueItemStateKey::decode(key).map(TaggedKey::QueueItemState),
			KeyTag::QueueDue => QueueDueKey::decode(key).map(TaggedKey::QueueDue),
			KeyTag::QueueAttempt => QueueAttemptKey::decode(key).map(TaggedKey::QueueAttempt),
			KeyTag::QueueKeyActive => QueueKeyActiveKey::decode(key).map(TaggedKey::QueueKeyActive),
			KeyTag::SortedViewRow => SortedViewRowKey::decode(key).map(TaggedKey::SortedViewRow),
			KeyTag::PartitionedSortedViewRow => {
				PartitionedSortedViewRowKey::decode(key).map(TaggedKey::PartitionedSortedViewRow)
			}
		}
	}
}

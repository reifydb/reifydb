// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Cow, cmp::Ordering};

use reifydb_codec::key::{encode_bytes, encode_u128_varint, encoded::EncodedKey};
use smallvec::SmallVec;

use crate::{
	interface::{
		catalog::{id::IndexId, metrics::MetricsId, object::ObjectId, storage::StorageId},
		store::Tier,
	},
	key::{
		catalog::{
			BindingKey, ColumnPropertyKey, DictionaryEntryIndexKey, DictionaryEntryKey, DictionaryKey,
			HandlerKey, IndexEntryKey, IndexKey, PrimaryKeyKey, RelationshipKey, SinkKey, SourceKey,
			SumTypeKey, TableKey, VariantHandlerKey, ViewKey, ViewQueueKey, ViewRingBufferKey,
			WindowedViewGroupKey,
		},
		column::{
			ColumnBlockKey, ColumnKey, ColumnSequenceKey, ColumnsKey, SeriesColumnBlockKey,
			TableColumnBlockKey,
		},
		config::ConfigStorageKey,
		flow::{FlowEdgeByFlowKey, FlowEdgeKey, FlowKey, FlowVersionKey},
		identity::{
			AuthenticationKey, AuthenticationMethodKey, GrantedRoleKey, IdentityAttributeKey,
			IdentityAttributeValueKey, IdentityKey, PolicyKey, PolicyOpKey, RoleKey, TokenKey,
		},
		metric::MetricStorageKey,
		namespace::{
			NamespaceBindingKey, NamespaceDictionaryKey, NamespaceFlowKey, NamespaceHandlerKey,
			NamespaceKey, NamespaceProcedureKey, NamespaceQueueKey, NamespaceRingBufferKey,
			NamespaceSeriesKey, NamespaceSinkKey, NamespaceSourceKey, NamespaceSumTypeKey,
			NamespaceTableKey, NamespaceViewKey, NamespaceWindowedViewGroupKey,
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
			PartitionedRowKey, PartitionedSortedViewRowKey, RowKey, RowSequenceKey, RowSettingsKey,
			RowShapeFieldKey, RowShapeKey, SortedViewRowKey, encode_sort_run,
		},
		series::{PartitionedSeriesRowKey, SeriesKey, SeriesPartitionMetadataKey, SeriesRowKey},
		system::{MigrationEventKey, MigrationKey, SystemSequenceKey, SystemVersionKey, VersionEpochKey},
		tag::KeyTag,
	},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MetricKey {
	Storage(MetricStorageKey),
}

#[derive(Debug, Clone, PartialEq, Hash)]
pub enum TaggedKey {
	Namespace(NamespaceKey),
	Table(TableKey),
	Row(RowKey),
	NamespaceTable(NamespaceTableKey),
	SystemSequence(SystemSequenceKey),
	Columns(ColumnsKey),
	Column(ColumnKey),
	RowSequence(RowSequenceKey),
	ColumnProperty(ColumnPropertyKey),
	SystemVersion(SystemVersionKey),
	Index(IndexKey),
	IndexEntry(IndexEntryKey),
	ColumnSequence(ColumnSequenceKey),
	View(ViewKey),
	ViewRingBuffer(ViewRingBufferKey),
	ViewQueue(ViewQueueKey),
	NamespaceView(NamespaceViewKey),
	PrimaryKey(PrimaryKeyKey),
	OperatorState(OperatorStateKey),
	RingBuffer(RingBufferKey),
	NamespaceRingBuffer(NamespaceRingBufferKey),
	RingBufferMetadata(RingBufferMetadataKey),
	Flow(FlowKey),
	NamespaceFlow(NamespaceFlowKey),
	Operator(OperatorKey),
	OperatorByFlow(OperatorByFlowKey),
	FlowEdge(FlowEdgeKey),
	FlowEdgeByFlow(FlowEdgeByFlowKey),
	OutputWatermark(OutputWatermarkKey),
	Dictionary(DictionaryKey),
	DictionaryEntry(DictionaryEntryKey),
	DictionaryEntryIndex(DictionaryEntryIndexKey),
	NamespaceDictionary(NamespaceDictionaryKey),
	Metric(MetricKey),
	FlowVersion(FlowVersionKey),
	RowShape(RowShapeKey),
	RowShapeField(RowShapeFieldKey),
	SumType(SumTypeKey),
	NamespaceSumType(NamespaceSumTypeKey),
	Handler(HandlerKey),
	NamespaceHandler(NamespaceHandlerKey),
	VariantHandler(VariantHandlerKey),
	Series(SeriesKey),
	NamespaceSeries(NamespaceSeriesKey),
	SeriesPartitionMetadata(SeriesPartitionMetadataKey),
	RingBufferEviction(RingBufferEvictionKey),
	ViewEviction(ViewEvictionKey),
	TableEviction(TableEvictionKey),
	SeriesEviction(SeriesEvictionKey),
	Identity(IdentityKey),
	Role(RoleKey),
	GrantedRole(GrantedRoleKey),
	Policy(PolicyKey),
	PolicyOp(PolicyOpKey),
	Migration(MigrationKey),
	MigrationEvent(MigrationEventKey),
	Authentication(AuthenticationKey),
	AuthenticationMethod(AuthenticationMethodKey),
	ConfigStorage(ConfigStorageKey),
	Token(TokenKey),
	Source(SourceKey),
	NamespaceSource(NamespaceSourceKey),
	Sink(SinkKey),
	NamespaceSink(NamespaceSinkKey),
	WindowedViewGroup(WindowedViewGroupKey),
	NamespaceWindowedViewGroup(NamespaceWindowedViewGroupKey),
	RowSettings(RowSettingsKey),
	Procedure(ProcedureKey),
	NamespaceProcedure(NamespaceProcedureKey),
	ProcedureParam(ProcedureParamKey),
	Binding(BindingKey),
	NamespaceBinding(NamespaceBindingKey),
	ColumnBlock(ColumnBlockKey),
	SeriesColumnBlock(SeriesColumnBlockKey),
	TableColumnBlock(TableColumnBlockKey),
	VersionEpoch(VersionEpochKey),
	IdentityAttribute(IdentityAttributeKey),
	IdentityAttributeValue(IdentityAttributeValueKey),
	PartitionedRow(PartitionedRowKey),
	Partition(PartitionKey),
	Queue(QueueKey),
	NamespaceQueue(NamespaceQueueKey),
	QueueDeduplication(QueueDeduplicationKey),
	Relationship(RelationshipKey),
	SeriesRow(SeriesRowKey),
	PartitionedSeriesRow(PartitionedSeriesRowKey),
	QueuePartition(QueuePartitionKey),
	QueueItemState(QueueItemStateKey),
	QueueDue(QueueDueKey),
	QueueAttempt(QueueAttemptKey),
	QueueKeyActive(QueueKeyActiveKey),
	SortedViewRow(SortedViewRowKey),
	PartitionedSortedViewRow(PartitionedSortedViewRowKey),
}

impl TaggedKey {
	pub fn kind(&self) -> KeyTag {
		match self {
			Self::Namespace(_) => KeyTag::Namespace,
			Self::Table(_) => KeyTag::Table,
			Self::Row(_) => KeyTag::Row,
			Self::NamespaceTable(_) => KeyTag::NamespaceTable,
			Self::SystemSequence(_) => KeyTag::SystemSequence,
			Self::Columns(_) => KeyTag::Columns,
			Self::Column(_) => KeyTag::Column,
			Self::RowSequence(_) => KeyTag::RowSequence,
			Self::ColumnProperty(_) => KeyTag::ColumnProperty,
			Self::SystemVersion(_) => KeyTag::SystemVersion,
			Self::Index(_) => KeyTag::Index,
			Self::IndexEntry(_) => KeyTag::IndexEntry,
			Self::ColumnSequence(_) => KeyTag::ColumnSequence,
			Self::View(_) => KeyTag::View,
			Self::ViewRingBuffer(_) => KeyTag::ViewRingBuffer,
			Self::ViewQueue(_) => KeyTag::ViewQueue,
			Self::NamespaceView(_) => KeyTag::NamespaceView,
			Self::PrimaryKey(_) => KeyTag::PrimaryKey,
			Self::OperatorState(_) => KeyTag::OperatorState,
			Self::RingBuffer(_) => KeyTag::RingBuffer,
			Self::NamespaceRingBuffer(_) => KeyTag::NamespaceRingBuffer,
			Self::RingBufferMetadata(_) => KeyTag::RingBufferMetadata,
			Self::Flow(_) => KeyTag::Flow,
			Self::NamespaceFlow(_) => KeyTag::NamespaceFlow,
			Self::Operator(_) => KeyTag::Operator,
			Self::OperatorByFlow(_) => KeyTag::OperatorByFlow,
			Self::FlowEdge(_) => KeyTag::FlowEdge,
			Self::FlowEdgeByFlow(_) => KeyTag::FlowEdgeByFlow,
			Self::OutputWatermark(_) => KeyTag::OutputWatermark,
			Self::Dictionary(_) => KeyTag::Dictionary,
			Self::DictionaryEntry(_) => KeyTag::DictionaryEntry,
			Self::DictionaryEntryIndex(_) => KeyTag::DictionaryEntryIndex,
			Self::NamespaceDictionary(_) => KeyTag::NamespaceDictionary,
			Self::Metric(_) => KeyTag::Metric,
			Self::FlowVersion(_) => KeyTag::FlowVersion,
			Self::RowShape(_) => KeyTag::RowShape,
			Self::RowShapeField(_) => KeyTag::RowShapeField,
			Self::SumType(_) => KeyTag::SumType,
			Self::NamespaceSumType(_) => KeyTag::NamespaceSumType,
			Self::Handler(_) => KeyTag::Handler,
			Self::NamespaceHandler(_) => KeyTag::NamespaceHandler,
			Self::VariantHandler(_) => KeyTag::VariantHandler,
			Self::Series(_) => KeyTag::Series,
			Self::NamespaceSeries(_) => KeyTag::NamespaceSeries,
			Self::SeriesPartitionMetadata(_) => KeyTag::SeriesPartitionMetadata,
			Self::RingBufferEviction(_) => KeyTag::RingBufferEviction,
			Self::ViewEviction(_) => KeyTag::ViewEviction,
			Self::TableEviction(_) => KeyTag::TableEviction,
			Self::SeriesEviction(_) => KeyTag::SeriesEviction,
			Self::Identity(_) => KeyTag::Identity,
			Self::Role(_) => KeyTag::Role,
			Self::GrantedRole(_) => KeyTag::GrantedRole,
			Self::Policy(_) => KeyTag::Policy,
			Self::PolicyOp(_) => KeyTag::PolicyOp,
			Self::Migration(_) => KeyTag::Migration,
			Self::MigrationEvent(_) => KeyTag::MigrationEvent,
			Self::Authentication(_) => KeyTag::Authentication,
			Self::AuthenticationMethod(_) => KeyTag::AuthenticationMethod,
			Self::ConfigStorage(_) => KeyTag::ConfigStorage,
			Self::Token(_) => KeyTag::Token,
			Self::Source(_) => KeyTag::Source,
			Self::NamespaceSource(_) => KeyTag::NamespaceSource,
			Self::Sink(_) => KeyTag::Sink,
			Self::NamespaceSink(_) => KeyTag::NamespaceSink,
			Self::WindowedViewGroup(_) => KeyTag::WindowedViewGroup,
			Self::NamespaceWindowedViewGroup(_) => KeyTag::NamespaceWindowedViewGroup,
			Self::RowSettings(_) => KeyTag::RowSettings,
			Self::Procedure(_) => KeyTag::Procedure,
			Self::NamespaceProcedure(_) => KeyTag::NamespaceProcedure,
			Self::ProcedureParam(_) => KeyTag::ProcedureParam,
			Self::Binding(_) => KeyTag::Binding,
			Self::NamespaceBinding(_) => KeyTag::NamespaceBinding,
			Self::ColumnBlock(_) => KeyTag::ColumnBlock,
			Self::SeriesColumnBlock(_) => KeyTag::SeriesColumnBlock,
			Self::TableColumnBlock(_) => KeyTag::TableColumnBlock,
			Self::VersionEpoch(_) => KeyTag::VersionEpoch,
			Self::IdentityAttribute(_) => KeyTag::IdentityAttribute,
			Self::IdentityAttributeValue(_) => KeyTag::IdentityAttributeValue,
			Self::PartitionedRow(_) => KeyTag::PartitionedRow,
			Self::Partition(_) => KeyTag::Partition,
			Self::Queue(_) => KeyTag::Queue,
			Self::NamespaceQueue(_) => KeyTag::NamespaceQueue,
			Self::QueueDeduplication(_) => KeyTag::QueueDeduplication,
			Self::Relationship(_) => KeyTag::Relationship,
			Self::SeriesRow(_) => KeyTag::SeriesRow,
			Self::PartitionedSeriesRow(_) => KeyTag::PartitionedSeriesRow,
			Self::QueuePartition(_) => KeyTag::QueuePartition,
			Self::QueueItemState(_) => KeyTag::QueueItemState,
			Self::QueueDue(_) => KeyTag::QueueDue,
			Self::QueueAttempt(_) => KeyTag::QueueAttempt,
			Self::QueueKeyActive(_) => KeyTag::QueueKeyActive,
			Self::SortedViewRow(_) => KeyTag::SortedViewRow,
			Self::PartitionedSortedViewRow(_) => KeyTag::PartitionedSortedViewRow,
		}
	}

	pub fn flow_storage(&self) -> Option<StorageId> {
		match self {
			Self::Row(key) => Some(key.storage),
			Self::PartitionedRow(key) => Some(key.storage),
			Self::SortedViewRow(key) => Some(key.storage),
			Self::PartitionedSortedViewRow(key) => Some(key.storage),
			Self::SeriesRow(key) => Some(key.storage),
			Self::PartitionedSeriesRow(key) => Some(key.storage),
			Self::RingBufferMetadata(key) => Some(key.storage),
			Self::SeriesPartitionMetadata(key) => Some(key.storage),
			Self::Partition(key) => StorageId::from_object(key.object),
			_ => None,
		}
	}

	pub fn encode(&self) -> EncodedKey {
		match self {
			Self::Namespace(key) => key.encode(),
			Self::Table(key) => key.encode(),
			Self::Row(key) => key.encode(),
			Self::NamespaceTable(key) => key.encode(),
			Self::SystemSequence(key) => key.encode(),
			Self::Columns(key) => key.encode(),
			Self::Column(key) => key.encode(),
			Self::RowSequence(key) => key.encode(),
			Self::ColumnProperty(key) => key.encode(),
			Self::SystemVersion(key) => key.encode(),
			Self::Index(key) => key.encode(),
			Self::IndexEntry(key) => key.encode(),
			Self::ColumnSequence(key) => key.encode(),
			Self::View(key) => key.encode(),
			Self::ViewRingBuffer(key) => key.encode(),
			Self::ViewQueue(key) => key.encode(),
			Self::NamespaceView(key) => key.encode(),
			Self::PrimaryKey(key) => key.encode(),
			Self::OperatorState(key) => key.encode(),
			Self::RingBuffer(key) => key.encode(),
			Self::NamespaceRingBuffer(key) => key.encode(),
			Self::RingBufferMetadata(key) => key.encode(),
			Self::Flow(key) => key.encode(),
			Self::NamespaceFlow(key) => key.encode(),
			Self::Operator(key) => key.encode(),
			Self::OperatorByFlow(key) => key.encode(),
			Self::FlowEdge(key) => key.encode(),
			Self::FlowEdgeByFlow(key) => key.encode(),
			Self::OutputWatermark(key) => key.encode(),
			Self::Dictionary(key) => key.encode(),
			Self::DictionaryEntry(key) => key.encode(),
			Self::DictionaryEntryIndex(key) => key.encode(),
			Self::NamespaceDictionary(key) => key.encode(),
			Self::Metric(MetricKey::Storage(key)) => key.encode(),
			Self::FlowVersion(key) => key.encode(),
			Self::RowShape(key) => key.encode(),
			Self::RowShapeField(key) => key.encode(),
			Self::SumType(key) => key.encode(),
			Self::NamespaceSumType(key) => key.encode(),
			Self::Handler(key) => key.encode(),
			Self::NamespaceHandler(key) => key.encode(),
			Self::VariantHandler(key) => key.encode(),
			Self::Series(key) => key.encode(),
			Self::NamespaceSeries(key) => key.encode(),
			Self::SeriesPartitionMetadata(key) => key.encode(),
			Self::RingBufferEviction(key) => key.encode(),
			Self::ViewEviction(key) => key.encode(),
			Self::TableEviction(key) => key.encode(),
			Self::SeriesEviction(key) => key.encode(),
			Self::Identity(key) => key.encode(),
			Self::Role(key) => key.encode(),
			Self::GrantedRole(key) => key.encode(),
			Self::Policy(key) => key.encode(),
			Self::PolicyOp(key) => key.encode(),
			Self::Migration(key) => key.encode(),
			Self::MigrationEvent(key) => key.encode(),
			Self::Authentication(key) => key.encode(),
			Self::AuthenticationMethod(key) => key.encode(),
			Self::ConfigStorage(key) => key.encode(),
			Self::Token(key) => key.encode(),
			Self::Source(key) => key.encode(),
			Self::NamespaceSource(key) => key.encode(),
			Self::Sink(key) => key.encode(),
			Self::NamespaceSink(key) => key.encode(),
			Self::WindowedViewGroup(key) => key.encode(),
			Self::NamespaceWindowedViewGroup(key) => key.encode(),
			Self::RowSettings(key) => key.encode(),
			Self::Procedure(key) => key.encode(),
			Self::NamespaceProcedure(key) => key.encode(),
			Self::ProcedureParam(key) => key.encode(),
			Self::Binding(key) => key.encode(),
			Self::NamespaceBinding(key) => key.encode(),
			Self::ColumnBlock(key) => key.encode(),
			Self::SeriesColumnBlock(key) => key.encode(),
			Self::TableColumnBlock(key) => key.encode(),
			Self::VersionEpoch(key) => key.encode(),
			Self::IdentityAttribute(key) => key.encode(),
			Self::IdentityAttributeValue(key) => key.encode(),
			Self::PartitionedRow(key) => key.encode(),
			Self::Partition(key) => key.encode(),
			Self::Queue(key) => key.encode(),
			Self::NamespaceQueue(key) => key.encode(),
			Self::QueueDeduplication(key) => key.encode(),
			Self::Relationship(key) => key.encode(),
			Self::SeriesRow(key) => key.encode(),
			Self::PartitionedSeriesRow(key) => key.encode(),
			Self::QueuePartition(key) => key.encode(),
			Self::QueueItemState(key) => key.encode(),
			Self::QueueDue(key) => key.encode(),
			Self::QueueAttempt(key) => key.encode(),
			Self::QueueKeyActive(key) => key.encode(),
			Self::SortedViewRow(key) => key.encode(),
			Self::PartitionedSortedViewRow(key) => key.encode(),
		}
	}

	pub fn decode(key: &EncodedKey) -> Option<Self> {
		match KeyTag::of(key)? {
			KeyTag::Namespace => NamespaceKey::decode(key).map(Self::Namespace),
			KeyTag::Table => TableKey::decode(key).map(Self::Table),
			KeyTag::Row => RowKey::decode(key).map(Self::Row),
			KeyTag::NamespaceTable => NamespaceTableKey::decode(key).map(Self::NamespaceTable),
			KeyTag::SystemSequence => SystemSequenceKey::decode(key).map(Self::SystemSequence),
			KeyTag::Columns => ColumnsKey::decode(key).map(Self::Columns),
			KeyTag::Column => ColumnKey::decode(key).map(Self::Column),
			KeyTag::RowSequence => RowSequenceKey::decode(key).map(Self::RowSequence),
			KeyTag::ColumnProperty => ColumnPropertyKey::decode(key).map(Self::ColumnProperty),
			KeyTag::SystemVersion => SystemVersionKey::decode(key).map(Self::SystemVersion),
			KeyTag::Index => IndexKey::decode(key).map(Self::Index),
			KeyTag::IndexEntry => IndexEntryKey::decode(key).map(Self::IndexEntry),
			KeyTag::ColumnSequence => ColumnSequenceKey::decode(key).map(Self::ColumnSequence),
			KeyTag::View => ViewKey::decode(key).map(Self::View),
			KeyTag::ViewRingBuffer => ViewRingBufferKey::decode(key).map(Self::ViewRingBuffer),
			KeyTag::ViewQueue => ViewQueueKey::decode(key).map(Self::ViewQueue),
			KeyTag::NamespaceView => NamespaceViewKey::decode(key).map(Self::NamespaceView),
			KeyTag::PrimaryKey => PrimaryKeyKey::decode(key).map(Self::PrimaryKey),
			KeyTag::OperatorState => OperatorStateKey::decode(key).map(Self::OperatorState),
			KeyTag::RingBuffer => RingBufferKey::decode(key).map(Self::RingBuffer),
			KeyTag::NamespaceRingBuffer => {
				NamespaceRingBufferKey::decode(key).map(Self::NamespaceRingBuffer)
			}
			KeyTag::RingBufferMetadata => RingBufferMetadataKey::decode(key).map(Self::RingBufferMetadata),
			KeyTag::Flow => FlowKey::decode(key).map(Self::Flow),
			KeyTag::NamespaceFlow => NamespaceFlowKey::decode(key).map(Self::NamespaceFlow),
			KeyTag::Operator => OperatorKey::decode(key).map(Self::Operator),
			KeyTag::OperatorByFlow => OperatorByFlowKey::decode(key).map(Self::OperatorByFlow),
			KeyTag::FlowEdge => FlowEdgeKey::decode(key).map(Self::FlowEdge),
			KeyTag::FlowEdgeByFlow => FlowEdgeByFlowKey::decode(key).map(Self::FlowEdgeByFlow),
			KeyTag::OutputWatermark => OutputWatermarkKey::decode(key).map(Self::OutputWatermark),
			KeyTag::Dictionary => DictionaryKey::decode(key).map(Self::Dictionary),
			KeyTag::DictionaryEntry => DictionaryEntryKey::decode(key).map(Self::DictionaryEntry),
			KeyTag::DictionaryEntryIndex => {
				DictionaryEntryIndexKey::decode(key).map(Self::DictionaryEntryIndex)
			}
			KeyTag::NamespaceDictionary => {
				NamespaceDictionaryKey::decode(key).map(Self::NamespaceDictionary)
			}
			KeyTag::Metric => decode_metric(key),
			KeyTag::FlowVersion => FlowVersionKey::decode(key).map(Self::FlowVersion),
			KeyTag::RowShape => RowShapeKey::decode(key).map(Self::RowShape),
			KeyTag::RowShapeField => RowShapeFieldKey::decode(key).map(Self::RowShapeField),
			KeyTag::SumType => SumTypeKey::decode(key).map(Self::SumType),
			KeyTag::NamespaceSumType => NamespaceSumTypeKey::decode(key).map(Self::NamespaceSumType),
			KeyTag::Handler => HandlerKey::decode(key).map(Self::Handler),
			KeyTag::NamespaceHandler => NamespaceHandlerKey::decode(key).map(Self::NamespaceHandler),
			KeyTag::VariantHandler => VariantHandlerKey::decode(key).map(Self::VariantHandler),
			KeyTag::Series => SeriesKey::decode(key).map(Self::Series),
			KeyTag::NamespaceSeries => NamespaceSeriesKey::decode(key).map(Self::NamespaceSeries),
			KeyTag::SeriesPartitionMetadata => {
				SeriesPartitionMetadataKey::decode(key).map(Self::SeriesPartitionMetadata)
			}
			KeyTag::RingBufferEviction => RingBufferEvictionKey::decode(key).map(Self::RingBufferEviction),
			KeyTag::ViewEviction => ViewEvictionKey::decode(key).map(Self::ViewEviction),
			KeyTag::TableEviction => TableEvictionKey::decode(key).map(Self::TableEviction),
			KeyTag::SeriesEviction => SeriesEvictionKey::decode(key).map(Self::SeriesEviction),
			KeyTag::Identity => IdentityKey::decode(key).map(Self::Identity),
			KeyTag::Role => RoleKey::decode(key).map(Self::Role),
			KeyTag::GrantedRole => GrantedRoleKey::decode(key).map(Self::GrantedRole),
			KeyTag::Policy => PolicyKey::decode(key).map(Self::Policy),
			KeyTag::PolicyOp => PolicyOpKey::decode(key).map(Self::PolicyOp),
			KeyTag::Migration => MigrationKey::decode(key).map(Self::Migration),
			KeyTag::MigrationEvent => MigrationEventKey::decode(key).map(Self::MigrationEvent),
			KeyTag::Authentication => AuthenticationKey::decode(key).map(Self::Authentication),
			KeyTag::AuthenticationMethod => {
				AuthenticationMethodKey::decode(key).map(Self::AuthenticationMethod)
			}
			KeyTag::ConfigStorage => ConfigStorageKey::decode(key).map(Self::ConfigStorage),
			KeyTag::Token => TokenKey::decode(key).map(Self::Token),
			KeyTag::Source => SourceKey::decode(key).map(Self::Source),
			KeyTag::NamespaceSource => NamespaceSourceKey::decode(key).map(Self::NamespaceSource),
			KeyTag::Sink => SinkKey::decode(key).map(Self::Sink),
			KeyTag::NamespaceSink => NamespaceSinkKey::decode(key).map(Self::NamespaceSink),
			KeyTag::WindowedViewGroup => WindowedViewGroupKey::decode(key).map(Self::WindowedViewGroup),
			KeyTag::NamespaceWindowedViewGroup => {
				NamespaceWindowedViewGroupKey::decode(key).map(Self::NamespaceWindowedViewGroup)
			}
			KeyTag::RowSettings => RowSettingsKey::decode(key).map(Self::RowSettings),
			KeyTag::Procedure => ProcedureKey::decode(key).map(Self::Procedure),
			KeyTag::NamespaceProcedure => NamespaceProcedureKey::decode(key).map(Self::NamespaceProcedure),
			KeyTag::ProcedureParam => ProcedureParamKey::decode(key).map(Self::ProcedureParam),
			KeyTag::Binding => BindingKey::decode(key).map(Self::Binding),
			KeyTag::NamespaceBinding => NamespaceBindingKey::decode(key).map(Self::NamespaceBinding),
			KeyTag::ColumnBlock => ColumnBlockKey::decode(key).map(Self::ColumnBlock),
			KeyTag::SeriesColumnBlock => SeriesColumnBlockKey::decode(key).map(Self::SeriesColumnBlock),
			KeyTag::TableColumnBlock => TableColumnBlockKey::decode(key).map(Self::TableColumnBlock),
			KeyTag::VersionEpoch => VersionEpochKey::decode(key).map(Self::VersionEpoch),
			KeyTag::IdentityAttribute => IdentityAttributeKey::decode(key).map(Self::IdentityAttribute),
			KeyTag::IdentityAttributeValue => {
				IdentityAttributeValueKey::decode(key).map(Self::IdentityAttributeValue)
			}
			KeyTag::PartitionedRow => PartitionedRowKey::decode(key).map(Self::PartitionedRow),
			KeyTag::Partition => PartitionKey::decode(key).map(Self::Partition),
			KeyTag::Queue => QueueKey::decode(key).map(Self::Queue),
			KeyTag::NamespaceQueue => NamespaceQueueKey::decode(key).map(Self::NamespaceQueue),
			KeyTag::QueueDeduplication => QueueDeduplicationKey::decode(key).map(Self::QueueDeduplication),
			KeyTag::Relationship => RelationshipKey::decode(key).map(Self::Relationship),
			KeyTag::SeriesRow => SeriesRowKey::decode(key).map(Self::SeriesRow),
			KeyTag::PartitionedSeriesRow => {
				PartitionedSeriesRowKey::decode(key).map(Self::PartitionedSeriesRow)
			}
			KeyTag::QueuePartition => QueuePartitionKey::decode(key).map(Self::QueuePartition),
			KeyTag::QueueItemState => QueueItemStateKey::decode(key).map(Self::QueueItemState),
			KeyTag::QueueDue => QueueDueKey::decode(key).map(Self::QueueDue),
			KeyTag::QueueAttempt => QueueAttemptKey::decode(key).map(Self::QueueAttempt),
			KeyTag::QueueKeyActive => QueueKeyActiveKey::decode(key).map(Self::QueueKeyActive),
			KeyTag::SortedViewRow => SortedViewRowKey::decode(key).map(Self::SortedViewRow),
			KeyTag::PartitionedSortedViewRow => {
				PartitionedSortedViewRowKey::decode(key).map(Self::PartitionedSortedViewRow)
			}
		}
	}
}

fn decode_metric(key: &EncodedKey) -> Option<TaggedKey> {
	MetricStorageKey::decode(key).map(MetricKey::Storage).map(TaggedKey::Metric)
}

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

impl From<IdentityKey> for TaggedKey {
	fn from(key: IdentityKey) -> Self {
		Self::Identity(key)
	}
}

impl From<RoleKey> for TaggedKey {
	fn from(key: RoleKey) -> Self {
		Self::Role(key)
	}
}

impl From<GrantedRoleKey> for TaggedKey {
	fn from(key: GrantedRoleKey) -> Self {
		Self::GrantedRole(key)
	}
}

impl From<PolicyKey> for TaggedKey {
	fn from(key: PolicyKey) -> Self {
		Self::Policy(key)
	}
}

impl From<PolicyOpKey> for TaggedKey {
	fn from(key: PolicyOpKey) -> Self {
		Self::PolicyOp(key)
	}
}

impl From<MigrationKey> for TaggedKey {
	fn from(key: MigrationKey) -> Self {
		Self::Migration(key)
	}
}

impl From<MigrationEventKey> for TaggedKey {
	fn from(key: MigrationEventKey) -> Self {
		Self::MigrationEvent(key)
	}
}

impl From<AuthenticationKey> for TaggedKey {
	fn from(key: AuthenticationKey) -> Self {
		Self::Authentication(key)
	}
}

impl From<AuthenticationMethodKey> for TaggedKey {
	fn from(key: AuthenticationMethodKey) -> Self {
		Self::AuthenticationMethod(key)
	}
}

impl From<ConfigStorageKey> for TaggedKey {
	fn from(key: ConfigStorageKey) -> Self {
		Self::ConfigStorage(key)
	}
}

impl From<TokenKey> for TaggedKey {
	fn from(key: TokenKey) -> Self {
		Self::Token(key)
	}
}

impl From<SourceKey> for TaggedKey {
	fn from(key: SourceKey) -> Self {
		Self::Source(key)
	}
}

impl From<NamespaceSourceKey> for TaggedKey {
	fn from(key: NamespaceSourceKey) -> Self {
		Self::NamespaceSource(key)
	}
}

impl From<SinkKey> for TaggedKey {
	fn from(key: SinkKey) -> Self {
		Self::Sink(key)
	}
}

impl From<NamespaceSinkKey> for TaggedKey {
	fn from(key: NamespaceSinkKey) -> Self {
		Self::NamespaceSink(key)
	}
}

impl From<WindowedViewGroupKey> for TaggedKey {
	fn from(key: WindowedViewGroupKey) -> Self {
		Self::WindowedViewGroup(key)
	}
}

impl From<NamespaceWindowedViewGroupKey> for TaggedKey {
	fn from(key: NamespaceWindowedViewGroupKey) -> Self {
		Self::NamespaceWindowedViewGroup(key)
	}
}

impl From<RowSettingsKey> for TaggedKey {
	fn from(key: RowSettingsKey) -> Self {
		Self::RowSettings(key)
	}
}

impl From<ProcedureKey> for TaggedKey {
	fn from(key: ProcedureKey) -> Self {
		Self::Procedure(key)
	}
}

impl From<NamespaceProcedureKey> for TaggedKey {
	fn from(key: NamespaceProcedureKey) -> Self {
		Self::NamespaceProcedure(key)
	}
}

impl From<ProcedureParamKey> for TaggedKey {
	fn from(key: ProcedureParamKey) -> Self {
		Self::ProcedureParam(key)
	}
}

impl From<BindingKey> for TaggedKey {
	fn from(key: BindingKey) -> Self {
		Self::Binding(key)
	}
}

impl From<NamespaceBindingKey> for TaggedKey {
	fn from(key: NamespaceBindingKey) -> Self {
		Self::NamespaceBinding(key)
	}
}

impl From<ColumnBlockKey> for TaggedKey {
	fn from(key: ColumnBlockKey) -> Self {
		Self::ColumnBlock(key)
	}
}

impl From<SeriesColumnBlockKey> for TaggedKey {
	fn from(key: SeriesColumnBlockKey) -> Self {
		Self::SeriesColumnBlock(key)
	}
}

impl From<TableColumnBlockKey> for TaggedKey {
	fn from(key: TableColumnBlockKey) -> Self {
		Self::TableColumnBlock(key)
	}
}

impl From<VersionEpochKey> for TaggedKey {
	fn from(key: VersionEpochKey) -> Self {
		Self::VersionEpoch(key)
	}
}

impl From<IdentityAttributeKey> for TaggedKey {
	fn from(key: IdentityAttributeKey) -> Self {
		Self::IdentityAttribute(key)
	}
}

impl From<IdentityAttributeValueKey> for TaggedKey {
	fn from(key: IdentityAttributeValueKey) -> Self {
		Self::IdentityAttributeValue(key)
	}
}

impl From<PartitionedRowKey> for TaggedKey {
	fn from(key: PartitionedRowKey) -> Self {
		Self::PartitionedRow(key)
	}
}

impl From<PartitionKey> for TaggedKey {
	fn from(key: PartitionKey) -> Self {
		Self::Partition(key)
	}
}

impl From<QueueKey> for TaggedKey {
	fn from(key: QueueKey) -> Self {
		Self::Queue(key)
	}
}

impl From<NamespaceQueueKey> for TaggedKey {
	fn from(key: NamespaceQueueKey) -> Self {
		Self::NamespaceQueue(key)
	}
}

impl From<QueueDeduplicationKey> for TaggedKey {
	fn from(key: QueueDeduplicationKey) -> Self {
		Self::QueueDeduplication(key)
	}
}

impl From<RelationshipKey> for TaggedKey {
	fn from(key: RelationshipKey) -> Self {
		Self::Relationship(key)
	}
}

impl From<SeriesRowKey> for TaggedKey {
	fn from(key: SeriesRowKey) -> Self {
		Self::SeriesRow(key)
	}
}

impl From<PartitionedSeriesRowKey> for TaggedKey {
	fn from(key: PartitionedSeriesRowKey) -> Self {
		Self::PartitionedSeriesRow(key)
	}
}

impl From<QueuePartitionKey> for TaggedKey {
	fn from(key: QueuePartitionKey) -> Self {
		Self::QueuePartition(key)
	}
}

impl From<QueueItemStateKey> for TaggedKey {
	fn from(key: QueueItemStateKey) -> Self {
		Self::QueueItemState(key)
	}
}

impl From<QueueDueKey> for TaggedKey {
	fn from(key: QueueDueKey) -> Self {
		Self::QueueDue(key)
	}
}

impl From<QueueAttemptKey> for TaggedKey {
	fn from(key: QueueAttemptKey) -> Self {
		Self::QueueAttempt(key)
	}
}

impl From<QueueKeyActiveKey> for TaggedKey {
	fn from(key: QueueKeyActiveKey) -> Self {
		Self::QueueKeyActive(key)
	}
}

impl From<SortedViewRowKey> for TaggedKey {
	fn from(key: SortedViewRowKey) -> Self {
		Self::SortedViewRow(key)
	}
}

impl From<PartitionedSortedViewRowKey> for TaggedKey {
	fn from(key: PartitionedSortedViewRowKey) -> Self {
		Self::PartitionedSortedViewRow(key)
	}
}

impl From<MetricKey> for TaggedKey {
	fn from(key: MetricKey) -> Self {
		Self::Metric(key)
	}
}

impl From<MetricStorageKey> for TaggedKey {
	fn from(key: MetricStorageKey) -> Self {
		Self::Metric(MetricKey::Storage(key))
	}
}

fn desc<T: Ord + ?Sized>(left: &T, right: &T) -> Ordering {
	right.cmp(left)
}

fn object_cmp(left: &ObjectId, right: &ObjectId) -> Ordering {
	left.type_tag().cmp(&right.type_tag()).then_with(|| right.as_u64().cmp(&left.as_u64()))
}

pub(crate) fn index_tag(index: &IndexId) -> u8 {
	match index {
		IndexId::Primary(_) => 0x01,
	}
}

fn tier_byte(tier: Tier) -> u8 {
	match tier {
		Tier::Buffer => 0x00,
		Tier::Persistent => 0x01,
	}
}

fn metrics_id_cmp(left: &MetricsId, right: &MetricsId) -> Ordering {
	match (left, right) {
		(MetricsId::System, MetricsId::System) => Ordering::Equal,
		(MetricsId::System, MetricsId::Object(_)) => Ordering::Less,
		(MetricsId::Object(_), MetricsId::System) => Ordering::Greater,
		(MetricsId::Object(left), MetricsId::Object(right)) => object_cmp(left, right),
	}
}

impl Ord for MetricKey {
	fn cmp(&self, other: &Self) -> Ordering {
		match (self, other) {
			(Self::Storage(left), Self::Storage(right)) => {
				desc(&tier_byte(left.tier), &tier_byte(right.tier))
					.then_with(|| metrics_id_cmp(&left.id, &right.id))
			}
		}
	}
}

impl PartialOrd for MetricKey {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Eq for TaggedKey {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Width {
	U8,
	U16,
	U32,
	U64,
	U128,
	Varint,
}

impl Width {
	fn byte_len(self) -> usize {
		match self {
			Self::U8 => 1,
			Self::U16 => 2,
			Self::U32 => 4,
			Self::U64 => 8,
			Self::U128 => 16,
			Self::Varint => 0,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteEncoding {
	Fixed,
	Escaped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RawEncoding {
	Verbatim,
	SortRun,
}

#[derive(Debug, Clone)]
pub enum Field<'a> {
	UAsc(Width, u128),
	UDesc(Width, u128),
	BytesDesc(ByteEncoding, Cow<'a, [u8]>),
	RawAsc(RawEncoding, Cow<'a, [u8]>),
}

impl Field<'_> {
	fn variant_rank(&self) -> u8 {
		match self {
			Self::UAsc(..) => 0,
			Self::UDesc(..) => 1,
			Self::BytesDesc(..) => 2,
			Self::RawAsc(..) => 3,
		}
	}

	pub fn encode(&self, out: &mut Vec<u8>) {
		match self {
			Self::UAsc(width, value) => {
				debug_assert!(
					!matches!(width, Width::Varint),
					"there is no ascending varint primitive in the key codec"
				);
				out.extend_from_slice(&value.to_be_bytes()[16 - width.byte_len()..]);
			}
			Self::UDesc(Width::Varint, value) => encode_u128_varint(*value, out),
			Self::UDesc(width, value) => {
				out.extend_from_slice(&(!*value).to_be_bytes()[16 - width.byte_len()..]);
			}
			Self::BytesDesc(ByteEncoding::Fixed, bytes) => out.extend(bytes.iter().map(|byte| !byte)),
			Self::BytesDesc(ByteEncoding::Escaped, bytes) => encode_bytes(bytes, out),
			Self::RawAsc(RawEncoding::Verbatim, bytes) => out.extend_from_slice(bytes),
			Self::RawAsc(RawEncoding::SortRun, bytes) => encode_sort_run(bytes, out),
		}
	}
}

impl Ord for Field<'_> {
	fn cmp(&self, other: &Self) -> Ordering {
		match (self, other) {
			(Self::UAsc(_, left), Self::UAsc(_, right)) => left.cmp(right),
			(Self::UDesc(_, left), Self::UDesc(_, right)) => right.cmp(left),
			(Self::BytesDesc(_, left), Self::BytesDesc(_, right)) => right.as_ref().cmp(left.as_ref()),
			(Self::RawAsc(_, left), Self::RawAsc(_, right)) => left.as_ref().cmp(right.as_ref()),
			(left, right) => left.variant_rank().cmp(&right.variant_rank()),
		}
	}
}

impl PartialOrd for Field<'_> {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl PartialEq for Field<'_> {
	fn eq(&self, other: &Self) -> bool {
		self.cmp(other) == Ordering::Equal
	}
}

impl Eq for Field<'_> {}

pub trait KeyFields {
	fn fields(&self) -> SmallVec<[Field<'_>; 6]>;
}

impl KeyFields for MetricKey {
	fn fields(&self) -> SmallVec<[Field<'_>; 6]> {
		match self {
			Self::Storage(key) => key.fields(),
		}
	}
}

impl KeyFields for TaggedKey {
	fn fields(&self) -> SmallVec<[Field<'_>; 6]> {
		match self {
			Self::Namespace(key) => key.fields(),
			Self::Table(key) => key.fields(),
			Self::Row(key) => key.fields(),
			Self::NamespaceTable(key) => key.fields(),
			Self::SystemSequence(key) => key.fields(),
			Self::Columns(key) => key.fields(),
			Self::Column(key) => key.fields(),
			Self::RowSequence(key) => key.fields(),
			Self::ColumnProperty(key) => key.fields(),
			Self::SystemVersion(key) => key.fields(),
			Self::Index(key) => key.fields(),
			Self::IndexEntry(key) => key.fields(),
			Self::ColumnSequence(key) => key.fields(),
			Self::View(key) => key.fields(),
			Self::ViewRingBuffer(key) => key.fields(),
			Self::ViewQueue(key) => key.fields(),
			Self::NamespaceView(key) => key.fields(),
			Self::PrimaryKey(key) => key.fields(),
			Self::OperatorState(key) => key.fields(),
			Self::RingBuffer(key) => key.fields(),
			Self::NamespaceRingBuffer(key) => key.fields(),
			Self::RingBufferMetadata(key) => key.fields(),
			Self::Flow(key) => key.fields(),
			Self::NamespaceFlow(key) => key.fields(),
			Self::Operator(key) => key.fields(),
			Self::OperatorByFlow(key) => key.fields(),
			Self::FlowEdge(key) => key.fields(),
			Self::FlowEdgeByFlow(key) => key.fields(),
			Self::OutputWatermark(key) => key.fields(),
			Self::Dictionary(key) => key.fields(),
			Self::DictionaryEntry(key) => key.fields(),
			Self::DictionaryEntryIndex(key) => key.fields(),
			Self::NamespaceDictionary(key) => key.fields(),
			Self::Metric(key) => key.fields(),
			Self::FlowVersion(key) => key.fields(),
			Self::RowShape(key) => key.fields(),
			Self::RowShapeField(key) => key.fields(),
			Self::SumType(key) => key.fields(),
			Self::NamespaceSumType(key) => key.fields(),
			Self::Handler(key) => key.fields(),
			Self::NamespaceHandler(key) => key.fields(),
			Self::VariantHandler(key) => key.fields(),
			Self::Series(key) => key.fields(),
			Self::NamespaceSeries(key) => key.fields(),
			Self::SeriesPartitionMetadata(key) => key.fields(),
			Self::RingBufferEviction(key) => key.fields(),
			Self::ViewEviction(key) => key.fields(),
			Self::TableEviction(key) => key.fields(),
			Self::SeriesEviction(key) => key.fields(),
			Self::Identity(key) => key.fields(),
			Self::Role(key) => key.fields(),
			Self::GrantedRole(key) => key.fields(),
			Self::Policy(key) => key.fields(),
			Self::PolicyOp(key) => key.fields(),
			Self::Migration(key) => key.fields(),
			Self::MigrationEvent(key) => key.fields(),
			Self::Authentication(key) => key.fields(),
			Self::AuthenticationMethod(key) => key.fields(),
			Self::ConfigStorage(key) => key.fields(),
			Self::Token(key) => key.fields(),
			Self::Source(key) => key.fields(),
			Self::NamespaceSource(key) => key.fields(),
			Self::Sink(key) => key.fields(),
			Self::NamespaceSink(key) => key.fields(),
			Self::WindowedViewGroup(key) => key.fields(),
			Self::NamespaceWindowedViewGroup(key) => key.fields(),
			Self::RowSettings(key) => key.fields(),
			Self::Procedure(key) => key.fields(),
			Self::NamespaceProcedure(key) => key.fields(),
			Self::ProcedureParam(key) => key.fields(),
			Self::Binding(key) => key.fields(),
			Self::NamespaceBinding(key) => key.fields(),
			Self::ColumnBlock(key) => key.fields(),
			Self::SeriesColumnBlock(key) => key.fields(),
			Self::TableColumnBlock(key) => key.fields(),
			Self::VersionEpoch(key) => key.fields(),
			Self::IdentityAttribute(key) => key.fields(),
			Self::IdentityAttributeValue(key) => key.fields(),
			Self::PartitionedRow(key) => key.fields(),
			Self::Partition(key) => key.fields(),
			Self::Queue(key) => key.fields(),
			Self::NamespaceQueue(key) => key.fields(),
			Self::QueueDeduplication(key) => key.fields(),
			Self::Relationship(key) => key.fields(),
			Self::SeriesRow(key) => key.fields(),
			Self::PartitionedSeriesRow(key) => key.fields(),
			Self::QueuePartition(key) => key.fields(),
			Self::QueueItemState(key) => key.fields(),
			Self::QueueDue(key) => key.fields(),
			Self::QueueAttempt(key) => key.fields(),
			Self::QueueKeyActive(key) => key.fields(),
			Self::SortedViewRow(key) => key.fields(),
			Self::PartitionedSortedViewRow(key) => key.fields(),
		}
	}
}

impl Ord for TaggedKey {
	fn cmp(&self, other: &Self) -> Ordering {
		match (self, other) {
			(Self::Namespace(left), Self::Namespace(right)) => left.cmp_fields(right),
			(Self::Table(left), Self::Table(right)) => left.cmp_fields(right),
			(Self::Row(left), Self::Row(right)) => left.cmp_fields(right),
			(Self::NamespaceTable(left), Self::NamespaceTable(right)) => left.cmp_fields(right),
			(Self::SystemSequence(left), Self::SystemSequence(right)) => left.cmp_fields(right),
			(Self::Columns(left), Self::Columns(right)) => left.cmp_fields(right),
			(Self::Column(left), Self::Column(right)) => left.cmp_fields(right),
			(Self::RowSequence(left), Self::RowSequence(right)) => left.cmp_fields(right),
			(Self::ColumnProperty(left), Self::ColumnProperty(right)) => left.cmp_fields(right),
			(Self::SystemVersion(left), Self::SystemVersion(right)) => left.cmp_fields(right),
			(Self::Index(left), Self::Index(right)) => left.cmp_fields(right),
			(Self::IndexEntry(left), Self::IndexEntry(right)) => left.cmp_fields(right),
			(Self::ColumnSequence(left), Self::ColumnSequence(right)) => left.cmp_fields(right),
			(Self::View(left), Self::View(right)) => left.cmp_fields(right),
			(Self::ViewRingBuffer(left), Self::ViewRingBuffer(right)) => left.cmp_fields(right),
			(Self::ViewQueue(left), Self::ViewQueue(right)) => left.cmp_fields(right),
			(Self::NamespaceView(left), Self::NamespaceView(right)) => left.cmp_fields(right),
			(Self::PrimaryKey(left), Self::PrimaryKey(right)) => left.cmp_fields(right),
			(Self::OperatorState(left), Self::OperatorState(right)) => left.cmp_fields(right),
			(Self::RingBuffer(left), Self::RingBuffer(right)) => left.cmp_fields(right),
			(Self::NamespaceRingBuffer(left), Self::NamespaceRingBuffer(right)) => left.cmp_fields(right),
			(Self::RingBufferMetadata(left), Self::RingBufferMetadata(right)) => left.cmp_fields(right),
			(Self::Flow(left), Self::Flow(right)) => left.cmp_fields(right),
			(Self::NamespaceFlow(left), Self::NamespaceFlow(right)) => left.cmp_fields(right),
			(Self::Operator(left), Self::Operator(right)) => left.cmp_fields(right),
			(Self::OperatorByFlow(left), Self::OperatorByFlow(right)) => left.cmp_fields(right),
			(Self::FlowEdge(left), Self::FlowEdge(right)) => left.cmp_fields(right),
			(Self::FlowEdgeByFlow(left), Self::FlowEdgeByFlow(right)) => left.cmp_fields(right),
			(Self::OutputWatermark(left), Self::OutputWatermark(right)) => left.cmp_fields(right),
			(Self::Dictionary(left), Self::Dictionary(right)) => left.cmp_fields(right),
			(Self::DictionaryEntry(left), Self::DictionaryEntry(right)) => left.cmp_fields(right),
			(Self::DictionaryEntryIndex(left), Self::DictionaryEntryIndex(right)) => left.cmp_fields(right),
			(Self::NamespaceDictionary(left), Self::NamespaceDictionary(right)) => left.cmp_fields(right),
			(Self::Metric(left), Self::Metric(right)) => left.cmp(right),
			(Self::FlowVersion(left), Self::FlowVersion(right)) => left.cmp_fields(right),
			(Self::RowShape(left), Self::RowShape(right)) => left.cmp_fields(right),
			(Self::RowShapeField(left), Self::RowShapeField(right)) => left.cmp_fields(right),
			(Self::SumType(left), Self::SumType(right)) => left.cmp_fields(right),
			(Self::NamespaceSumType(left), Self::NamespaceSumType(right)) => left.cmp_fields(right),
			(Self::Handler(left), Self::Handler(right)) => left.cmp_fields(right),
			(Self::NamespaceHandler(left), Self::NamespaceHandler(right)) => left.cmp_fields(right),
			(Self::VariantHandler(left), Self::VariantHandler(right)) => left.cmp_fields(right),
			(Self::Series(left), Self::Series(right)) => left.cmp_fields(right),
			(Self::NamespaceSeries(left), Self::NamespaceSeries(right)) => left.cmp_fields(right),
			(Self::SeriesPartitionMetadata(left), Self::SeriesPartitionMetadata(right)) => {
				left.cmp_fields(right)
			}
			(Self::RingBufferEviction(left), Self::RingBufferEviction(right)) => left.cmp_fields(right),
			(Self::ViewEviction(left), Self::ViewEviction(right)) => left.cmp_fields(right),
			(Self::TableEviction(left), Self::TableEviction(right)) => left.cmp_fields(right),
			(Self::SeriesEviction(left), Self::SeriesEviction(right)) => left.cmp_fields(right),
			(Self::Identity(left), Self::Identity(right)) => left.cmp_fields(right),
			(Self::Role(left), Self::Role(right)) => left.cmp_fields(right),
			(Self::GrantedRole(left), Self::GrantedRole(right)) => left.cmp_fields(right),
			(Self::Policy(left), Self::Policy(right)) => left.cmp_fields(right),
			(Self::PolicyOp(left), Self::PolicyOp(right)) => left.cmp_fields(right),
			(Self::Migration(left), Self::Migration(right)) => left.cmp_fields(right),
			(Self::MigrationEvent(left), Self::MigrationEvent(right)) => left.cmp_fields(right),
			(Self::Authentication(left), Self::Authentication(right)) => left.cmp_fields(right),
			(Self::AuthenticationMethod(left), Self::AuthenticationMethod(right)) => left.cmp_fields(right),
			(Self::ConfigStorage(left), Self::ConfigStorage(right)) => left.cmp_fields(right),
			(Self::Token(left), Self::Token(right)) => left.cmp_fields(right),
			(Self::Source(left), Self::Source(right)) => left.cmp_fields(right),
			(Self::NamespaceSource(left), Self::NamespaceSource(right)) => left.cmp_fields(right),
			(Self::Sink(left), Self::Sink(right)) => left.cmp_fields(right),
			(Self::NamespaceSink(left), Self::NamespaceSink(right)) => left.cmp_fields(right),
			(Self::WindowedViewGroup(left), Self::WindowedViewGroup(right)) => left.cmp_fields(right),
			(Self::NamespaceWindowedViewGroup(left), Self::NamespaceWindowedViewGroup(right)) => {
				left.cmp_fields(right)
			}
			(Self::RowSettings(left), Self::RowSettings(right)) => left.cmp_fields(right),
			(Self::Procedure(left), Self::Procedure(right)) => left.cmp_fields(right),
			(Self::NamespaceProcedure(left), Self::NamespaceProcedure(right)) => left.cmp_fields(right),
			(Self::ProcedureParam(left), Self::ProcedureParam(right)) => left.cmp_fields(right),
			(Self::Binding(left), Self::Binding(right)) => left.cmp_fields(right),
			(Self::NamespaceBinding(left), Self::NamespaceBinding(right)) => left.cmp_fields(right),
			(Self::ColumnBlock(left), Self::ColumnBlock(right)) => left.cmp_fields(right),
			(Self::SeriesColumnBlock(left), Self::SeriesColumnBlock(right)) => left.cmp_fields(right),
			(Self::TableColumnBlock(left), Self::TableColumnBlock(right)) => left.cmp_fields(right),
			(Self::VersionEpoch(left), Self::VersionEpoch(right)) => left.cmp_fields(right),
			(Self::IdentityAttribute(left), Self::IdentityAttribute(right)) => left.cmp_fields(right),
			(Self::IdentityAttributeValue(left), Self::IdentityAttributeValue(right)) => {
				left.cmp_fields(right)
			}
			(Self::PartitionedRow(left), Self::PartitionedRow(right)) => left.cmp_fields(right),
			(Self::Partition(left), Self::Partition(right)) => left.cmp_fields(right),
			(Self::Queue(left), Self::Queue(right)) => left.cmp_fields(right),
			(Self::NamespaceQueue(left), Self::NamespaceQueue(right)) => left.cmp_fields(right),
			(Self::QueueDeduplication(left), Self::QueueDeduplication(right)) => left.cmp_fields(right),
			(Self::Relationship(left), Self::Relationship(right)) => left.cmp_fields(right),
			(Self::SeriesRow(left), Self::SeriesRow(right)) => left.cmp_fields(right),
			(Self::PartitionedSeriesRow(left), Self::PartitionedSeriesRow(right)) => left.cmp_fields(right),
			(Self::QueuePartition(left), Self::QueuePartition(right)) => left.cmp_fields(right),
			(Self::QueueItemState(left), Self::QueueItemState(right)) => left.cmp_fields(right),
			(Self::QueueDue(left), Self::QueueDue(right)) => left.cmp_fields(right),
			(Self::QueueAttempt(left), Self::QueueAttempt(right)) => left.cmp_fields(right),
			(Self::QueueKeyActive(left), Self::QueueKeyActive(right)) => left.cmp_fields(right),
			(Self::SortedViewRow(left), Self::SortedViewRow(right)) => left.cmp_fields(right),
			(Self::PartitionedSortedViewRow(left), Self::PartitionedSortedViewRow(right)) => {
				left.cmp_fields(right)
			}
			_ => desc(&(self.kind() as u8), &(other.kind() as u8))
				.then_with(|| self.fields().cmp(&other.fields())),
		}
	}
}

impl PartialOrd for TaggedKey {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

#[cfg(test)]
mod tests;

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cmp::Ordering;

use crate::{
	interface::{
		catalog::{id::index::IndexId, metrics::MetricsId, object::ObjectId},
		store::Tier,
	},
	key::any::{MetricKey, TaggedKey, field::KeyFields},
};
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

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
			(MetricKey::Storage(left), MetricKey::Storage(right)) => {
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
			(TaggedKey::Namespace(left), TaggedKey::Namespace(right)) => left.cmp_fields(right),
			(TaggedKey::Table(left), TaggedKey::Table(right)) => left.cmp_fields(right),
			(TaggedKey::Row(left), TaggedKey::Row(right)) => left.cmp_fields(right),
			(TaggedKey::NamespaceTable(left), TaggedKey::NamespaceTable(right)) => left.cmp_fields(right),
			(TaggedKey::SystemSequence(left), TaggedKey::SystemSequence(right)) => left.cmp_fields(right),
			(TaggedKey::Columns(left), TaggedKey::Columns(right)) => left.cmp_fields(right),
			(TaggedKey::Column(left), TaggedKey::Column(right)) => left.cmp_fields(right),
			(TaggedKey::RowSequence(left), TaggedKey::RowSequence(right)) => left.cmp_fields(right),
			(TaggedKey::ColumnProperty(left), TaggedKey::ColumnProperty(right)) => left.cmp_fields(right),
			(TaggedKey::SystemVersion(left), TaggedKey::SystemVersion(right)) => left.cmp_fields(right),
			(TaggedKey::Index(left), TaggedKey::Index(right)) => left.cmp_fields(right),
			(TaggedKey::IndexEntry(left), TaggedKey::IndexEntry(right)) => left.cmp_fields(right),
			(TaggedKey::ColumnSequence(left), TaggedKey::ColumnSequence(right)) => left.cmp_fields(right),
			(TaggedKey::View(left), TaggedKey::View(right)) => left.cmp_fields(right),
			(TaggedKey::ViewRingBuffer(left), TaggedKey::ViewRingBuffer(right)) => left.cmp_fields(right),
			(TaggedKey::ViewQueue(left), TaggedKey::ViewQueue(right)) => left.cmp_fields(right),
			(TaggedKey::NamespaceView(left), TaggedKey::NamespaceView(right)) => left.cmp_fields(right),
			(TaggedKey::PrimaryKey(left), TaggedKey::PrimaryKey(right)) => left.cmp_fields(right),
			(TaggedKey::OperatorState(left), TaggedKey::OperatorState(right)) => left.cmp_fields(right),
			(TaggedKey::RingBuffer(left), TaggedKey::RingBuffer(right)) => left.cmp_fields(right),
			(TaggedKey::NamespaceRingBuffer(left), TaggedKey::NamespaceRingBuffer(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::RingBufferMetadata(left), TaggedKey::RingBufferMetadata(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::Flow(left), TaggedKey::Flow(right)) => left.cmp_fields(right),
			(TaggedKey::NamespaceFlow(left), TaggedKey::NamespaceFlow(right)) => left.cmp_fields(right),
			(TaggedKey::Operator(left), TaggedKey::Operator(right)) => left.cmp_fields(right),
			(TaggedKey::OperatorByFlow(left), TaggedKey::OperatorByFlow(right)) => left.cmp_fields(right),
			(TaggedKey::FlowEdge(left), TaggedKey::FlowEdge(right)) => left.cmp_fields(right),
			(TaggedKey::FlowEdgeByFlow(left), TaggedKey::FlowEdgeByFlow(right)) => left.cmp_fields(right),
			(TaggedKey::OutputWatermark(left), TaggedKey::OutputWatermark(right)) => left.cmp_fields(right),
			(TaggedKey::Dictionary(left), TaggedKey::Dictionary(right)) => left.cmp_fields(right),
			(TaggedKey::DictionaryEntry(left), TaggedKey::DictionaryEntry(right)) => left.cmp_fields(right),
			(TaggedKey::DictionaryEntryIndex(left), TaggedKey::DictionaryEntryIndex(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::NamespaceDictionary(left), TaggedKey::NamespaceDictionary(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::Metric(left), TaggedKey::Metric(right)) => left.cmp(right),
			(TaggedKey::FlowVersion(left), TaggedKey::FlowVersion(right)) => left.cmp_fields(right),
			(TaggedKey::RowShape(left), TaggedKey::RowShape(right)) => left.cmp_fields(right),
			(TaggedKey::RowShapeField(left), TaggedKey::RowShapeField(right)) => left.cmp_fields(right),
			(TaggedKey::SumType(left), TaggedKey::SumType(right)) => left.cmp_fields(right),
			(TaggedKey::NamespaceSumType(left), TaggedKey::NamespaceSumType(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::Handler(left), TaggedKey::Handler(right)) => left.cmp_fields(right),
			(TaggedKey::NamespaceHandler(left), TaggedKey::NamespaceHandler(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::VariantHandler(left), TaggedKey::VariantHandler(right)) => left.cmp_fields(right),
			(TaggedKey::Series(left), TaggedKey::Series(right)) => left.cmp_fields(right),
			(TaggedKey::NamespaceSeries(left), TaggedKey::NamespaceSeries(right)) => left.cmp_fields(right),
			(TaggedKey::SeriesPartitionMetadata(left), TaggedKey::SeriesPartitionMetadata(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::RingBufferEviction(left), TaggedKey::RingBufferEviction(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::ViewEviction(left), TaggedKey::ViewEviction(right)) => left.cmp_fields(right),
			(TaggedKey::TableEviction(left), TaggedKey::TableEviction(right)) => left.cmp_fields(right),
			(TaggedKey::SeriesEviction(left), TaggedKey::SeriesEviction(right)) => left.cmp_fields(right),
			(TaggedKey::Identity(left), TaggedKey::Identity(right)) => left.cmp_fields(right),
			(TaggedKey::Role(left), TaggedKey::Role(right)) => left.cmp_fields(right),
			(TaggedKey::GrantedRole(left), TaggedKey::GrantedRole(right)) => left.cmp_fields(right),
			(TaggedKey::Policy(left), TaggedKey::Policy(right)) => left.cmp_fields(right),
			(TaggedKey::PolicyOp(left), TaggedKey::PolicyOp(right)) => left.cmp_fields(right),
			(TaggedKey::Migration(left), TaggedKey::Migration(right)) => left.cmp_fields(right),
			(TaggedKey::MigrationEvent(left), TaggedKey::MigrationEvent(right)) => left.cmp_fields(right),
			(TaggedKey::Authentication(left), TaggedKey::Authentication(right)) => left.cmp_fields(right),
			(TaggedKey::AuthenticationMethod(left), TaggedKey::AuthenticationMethod(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::ConfigStorage(left), TaggedKey::ConfigStorage(right)) => left.cmp_fields(right),
			(TaggedKey::Token(left), TaggedKey::Token(right)) => left.cmp_fields(right),
			(TaggedKey::TokenByValue(left), TaggedKey::TokenByValue(right)) => left.cmp_fields(right),
			(TaggedKey::Source(left), TaggedKey::Source(right)) => left.cmp_fields(right),
			(TaggedKey::NamespaceSource(left), TaggedKey::NamespaceSource(right)) => left.cmp_fields(right),
			(TaggedKey::Sink(left), TaggedKey::Sink(right)) => left.cmp_fields(right),
			(TaggedKey::NamespaceSink(left), TaggedKey::NamespaceSink(right)) => left.cmp_fields(right),
			(TaggedKey::WindowedViewGroup(left), TaggedKey::WindowedViewGroup(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::NamespaceWindowedViewGroup(left), TaggedKey::NamespaceWindowedViewGroup(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::RowSettings(left), TaggedKey::RowSettings(right)) => left.cmp_fields(right),
			(TaggedKey::Procedure(left), TaggedKey::Procedure(right)) => left.cmp_fields(right),
			(TaggedKey::NamespaceProcedure(left), TaggedKey::NamespaceProcedure(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::ProcedureParam(left), TaggedKey::ProcedureParam(right)) => left.cmp_fields(right),
			(TaggedKey::Binding(left), TaggedKey::Binding(right)) => left.cmp_fields(right),
			(TaggedKey::NamespaceBinding(left), TaggedKey::NamespaceBinding(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::ColumnBlock(left), TaggedKey::ColumnBlock(right)) => left.cmp_fields(right),
			(TaggedKey::SeriesColumnBlock(left), TaggedKey::SeriesColumnBlock(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::TableColumnBlock(left), TaggedKey::TableColumnBlock(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::VersionEpoch(left), TaggedKey::VersionEpoch(right)) => left.cmp_fields(right),
			(TaggedKey::IdentityAttribute(left), TaggedKey::IdentityAttribute(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::IdentityAttributeValue(left), TaggedKey::IdentityAttributeValue(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::PartitionedRow(left), TaggedKey::PartitionedRow(right)) => left.cmp_fields(right),
			(TaggedKey::Partition(left), TaggedKey::Partition(right)) => left.cmp_fields(right),
			(TaggedKey::Queue(left), TaggedKey::Queue(right)) => left.cmp_fields(right),
			(TaggedKey::NamespaceQueue(left), TaggedKey::NamespaceQueue(right)) => left.cmp_fields(right),
			(TaggedKey::QueueDeduplication(left), TaggedKey::QueueDeduplication(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::Relationship(left), TaggedKey::Relationship(right)) => left.cmp_fields(right),
			(TaggedKey::SeriesRow(left), TaggedKey::SeriesRow(right)) => left.cmp_fields(right),
			(TaggedKey::PartitionedSeriesRow(left), TaggedKey::PartitionedSeriesRow(right)) => {
				left.cmp_fields(right)
			}
			(TaggedKey::QueuePartition(left), TaggedKey::QueuePartition(right)) => left.cmp_fields(right),
			(TaggedKey::QueueItemState(left), TaggedKey::QueueItemState(right)) => left.cmp_fields(right),
			(TaggedKey::QueueDue(left), TaggedKey::QueueDue(right)) => left.cmp_fields(right),
			(TaggedKey::QueueAttempt(left), TaggedKey::QueueAttempt(right)) => left.cmp_fields(right),
			(TaggedKey::QueueKeyActive(left), TaggedKey::QueueKeyActive(right)) => left.cmp_fields(right),
			(TaggedKey::SortedViewRow(left), TaggedKey::SortedViewRow(right)) => left.cmp_fields(right),
			(TaggedKey::PartitionedSortedViewRow(left), TaggedKey::PartitionedSortedViewRow(right)) => {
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

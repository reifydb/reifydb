// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Cow, cmp::Ordering};

use reifydb_codec::key::{encode_bytes, encode_u128_varint};
use smallvec::SmallVec;

use crate::key::{
	any::{MetricKey, TaggedKey},
	row::sorted::encode_sort_run,
};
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

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Cow, cmp::Ordering};

use reifydb_codec::key::{encode_bytes, encode_u128_varint};
use smallvec::SmallVec;

use crate::key::{any::TaggedKey, row::sorted::encode_sort_run};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Width {
	U8,
	U16,
	U32,
	U64,
	Varint,
}

impl Width {
	fn byte_len(self) -> usize {
		match self {
			Self::U8 => 1,
			Self::U16 => 2,
			Self::U32 => 4,
			Self::U64 => 8,
			Width::Varint => 0,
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
			Field::UAsc(..) => 0,
			Field::UDesc(..) => 1,
			Field::BytesDesc(..) => 2,
			Field::RawAsc(..) => 3,
		}
	}

	pub fn is_fixed_width_number(&self) -> bool {
		matches!(self, Field::UAsc(width, _) | Field::UDesc(width, _) if !matches!(width, Width::Varint))
	}

	pub fn encode(&self, out: &mut Vec<u8>) {
		match self {
			Field::UAsc(width, value) => {
				debug_assert!(
					!matches!(width, Width::Varint),
					"there is no ascending varint primitive in the key codec"
				);
				out.extend_from_slice(&value.to_be_bytes()[16 - width.byte_len()..]);
			}
			Field::UDesc(Width::Varint, value) => encode_u128_varint(*value, out),
			Field::UDesc(width, value) => {
				out.extend_from_slice(&(!*value).to_be_bytes()[16 - width.byte_len()..]);
			}
			Field::BytesDesc(ByteEncoding::Fixed, bytes) => out.extend(bytes.iter().map(|byte| !byte)),
			Field::BytesDesc(ByteEncoding::Escaped, bytes) => encode_bytes(bytes, out),
			Field::RawAsc(RawEncoding::Verbatim, bytes) => out.extend_from_slice(bytes),
			Field::RawAsc(RawEncoding::SortRun, bytes) => encode_sort_run(bytes, out),
		}
	}
}

impl Ord for Field<'_> {
	fn cmp(&self, other: &Self) -> Ordering {
		match (self, other) {
			(Field::UAsc(_, left), Field::UAsc(_, right)) => left.cmp(right),
			(Field::UDesc(_, left), Field::UDesc(_, right)) => right.cmp(left),
			(Field::BytesDesc(_, left), Field::BytesDesc(_, right)) => right.as_ref().cmp(left.as_ref()),
			(Field::RawAsc(_, left), Field::RawAsc(_, right)) => left.as_ref().cmp(right.as_ref()),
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

impl KeyFields for TaggedKey {
	fn fields(&self) -> SmallVec<[Field<'_>; 6]> {
		match self {
			TaggedKey::Namespace(key) => key.fields(),
			TaggedKey::Table(key) => key.fields(),
			TaggedKey::Row(key) => key.fields(),
			TaggedKey::NamespaceTable(key) => key.fields(),
			TaggedKey::SystemSequence(key) => key.fields(),
			TaggedKey::Columns(key) => key.fields(),
			TaggedKey::Column(key) => key.fields(),
			TaggedKey::RowSequence(key) => key.fields(),
			TaggedKey::ColumnProperty(key) => key.fields(),
			TaggedKey::SystemVersion(key) => key.fields(),
			TaggedKey::Index(key) => key.fields(),
			TaggedKey::IndexEntry(key) => key.fields(),
			TaggedKey::ColumnSequence(key) => key.fields(),
			TaggedKey::View(key) => key.fields(),
			TaggedKey::ViewRingBuffer(key) => key.fields(),
			TaggedKey::ViewQueue(key) => key.fields(),
			TaggedKey::NamespaceView(key) => key.fields(),
			TaggedKey::PrimaryKey(key) => key.fields(),
			TaggedKey::OperatorState(key) => key.fields(),
			TaggedKey::RingBuffer(key) => key.fields(),
			TaggedKey::NamespaceRingBuffer(key) => key.fields(),
			TaggedKey::RingBufferMetadata(key) => key.fields(),
			TaggedKey::Flow(key) => key.fields(),
			TaggedKey::NamespaceFlow(key) => key.fields(),
			TaggedKey::Operator(key) => key.fields(),
			TaggedKey::OperatorByFlow(key) => key.fields(),
			TaggedKey::FlowEdge(key) => key.fields(),
			TaggedKey::FlowEdgeByFlow(key) => key.fields(),
			TaggedKey::OutputWatermark(key) => key.fields(),
			TaggedKey::EventTimeWatermark(key) => key.fields(),
			TaggedKey::Dictionary(key) => key.fields(),
			TaggedKey::DictionaryEntry(key) => key.fields(),
			TaggedKey::DictionaryEntryIndex(key) => key.fields(),
			TaggedKey::NamespaceDictionary(key) => key.fields(),
			TaggedKey::FlowVersion(key) => key.fields(),
			TaggedKey::RowShape(key) => key.fields(),
			TaggedKey::RowShapeField(key) => key.fields(),
			TaggedKey::SumType(key) => key.fields(),
			TaggedKey::NamespaceSumType(key) => key.fields(),
			TaggedKey::Handler(key) => key.fields(),
			TaggedKey::NamespaceHandler(key) => key.fields(),
			TaggedKey::VariantHandler(key) => key.fields(),
			TaggedKey::Series(key) => key.fields(),
			TaggedKey::NamespaceSeries(key) => key.fields(),
			TaggedKey::SeriesPartitionMetadata(key) => key.fields(),
			TaggedKey::RingBufferEviction(key) => key.fields(),
			TaggedKey::ViewEviction(key) => key.fields(),
			TaggedKey::TableEviction(key) => key.fields(),
			TaggedKey::SeriesEviction(key) => key.fields(),
			TaggedKey::Identity(key) => key.fields(),
			TaggedKey::Role(key) => key.fields(),
			TaggedKey::GrantedRole(key) => key.fields(),
			TaggedKey::Policy(key) => key.fields(),
			TaggedKey::PolicyOp(key) => key.fields(),
			TaggedKey::Migration(key) => key.fields(),
			TaggedKey::MigrationEvent(key) => key.fields(),
			TaggedKey::Authentication(key) => key.fields(),
			TaggedKey::AuthenticationMethod(key) => key.fields(),
			TaggedKey::ConfigStorage(key) => key.fields(),
			TaggedKey::Token(key) => key.fields(),
			TaggedKey::TokenByValue(key) => key.fields(),
			TaggedKey::Test(key) => key.fields(),
			TaggedKey::NamespaceTest(key) => key.fields(),
			TaggedKey::Source(key) => key.fields(),
			TaggedKey::NamespaceSource(key) => key.fields(),
			TaggedKey::Sink(key) => key.fields(),
			TaggedKey::NamespaceSink(key) => key.fields(),
			TaggedKey::WindowedViewGroup(key) => key.fields(),
			TaggedKey::NamespaceWindowedViewGroup(key) => key.fields(),
			TaggedKey::DurableSubscription(key) => key.fields(),
			TaggedKey::NamespaceDurableSubscription(key) => key.fields(),
			TaggedKey::RowSettings(key) => key.fields(),
			TaggedKey::Procedure(key) => key.fields(),
			TaggedKey::NamespaceProcedure(key) => key.fields(),
			TaggedKey::ProcedureParam(key) => key.fields(),
			TaggedKey::Binding(key) => key.fields(),
			TaggedKey::NamespaceBinding(key) => key.fields(),
			TaggedKey::ColumnBlock(key) => key.fields(),
			TaggedKey::SeriesColumnBlock(key) => key.fields(),
			TaggedKey::VersionEpoch(key) => key.fields(),
			TaggedKey::IdentityAttribute(key) => key.fields(),
			TaggedKey::IdentityAttributeValue(key) => key.fields(),
			TaggedKey::PartitionedRow(key) => key.fields(),
			TaggedKey::Partition(key) => key.fields(),
			TaggedKey::Queue(key) => key.fields(),
			TaggedKey::NamespaceQueue(key) => key.fields(),
			TaggedKey::QueueDeduplication(key) => key.fields(),
			TaggedKey::Relationship(key) => key.fields(),
			TaggedKey::SeriesRow(key) => key.fields(),
			TaggedKey::PartitionedSeriesRow(key) => key.fields(),
			TaggedKey::QueuePartition(key) => key.fields(),
			TaggedKey::QueueItemState(key) => key.fields(),
			TaggedKey::QueueDue(key) => key.fields(),
			TaggedKey::QueueAttempt(key) => key.fields(),
			TaggedKey::QueueKeyActive(key) => key.fields(),
			TaggedKey::SortedViewRow(key) => key.fields(),
			TaggedKey::PartitionedSortedViewRow(key) => key.fields(),
		}
	}
}

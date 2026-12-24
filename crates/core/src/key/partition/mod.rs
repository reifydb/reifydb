// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Cow, ops::Bound};

use reifydb_codec::key::{
	deserializer::KeyDeserializer,
	encoded::{EncodedKey, EncodedKeyRange},
	serializer::KeySerializer,
};
use reifydb_macro::KeyCodec;
use reifydb_value::value::partition::{Partition, PartitionSpan};

use super::KeyTag;
use crate::{
	interface::catalog::{object::ObjectId, storage::StorageId},
	key::{
		any::field::{Field, KeyFields, RawEncoding, Width},
		bound::{OwnedField, TaggedKeyBound, TaggedKeyBoundRange, object_fields},
		catalog::{KeyDeserializerCatalogExt, KeySerializerCatalogExt},
		row::sorted::{
			SORT_RUN_END, SORT_RUN_MARKER, SORT_RUN_ZERO, bound_storage_of, encode_sort_run,
			read_sort_run_bytes,
		},
	},
};

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = Partition)]
pub struct PartitionKey {
	pub object: ObjectId,
	pub partition: Partition,
}

impl PartitionKey {
	pub fn new(object: impl Into<ObjectId>, partition: Partition) -> Self {
		Self {
			object: object.into(),
			partition,
		}
	}

	pub fn encoded(object: impl Into<ObjectId>, partition: Partition) -> EncodedKey {
		Self::new(object, partition).encode()
	}

	pub fn full_scan(object: impl Into<ObjectId>) -> TaggedKeyBoundRange {
		let object = object.into();
		TaggedKeyBoundRange::start_end(
			TaggedKeyBound::prefix(Self::TAG, object_fields(object)),
			TaggedKeyBound::prefix(Self::TAG, object_fields(object.prev())),
		)
	}

	pub fn range_storage_of(range: &EncodedKeyRange) -> Option<StorageId> {
		let (Bound::Included(end) | Bound::Excluded(end)) = &range.end else {
			return None;
		};
		if KeyTag::of(end)? != Self::TAG {
			return None;
		}
		bound_storage_of(&range.start, Self::TAG)
	}
}

pub(crate) fn extend_partition(serializer: &mut KeySerializer, partition: &Partition) {
	encode_sort_run(partition.as_bytes(), serializer);
}

pub(crate) fn read_partition(de: &mut KeyDeserializer) -> Option<Partition> {
	read_sort_run_bytes(de).map(|bytes| Partition::from_encoded(&bytes))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionEdge<'a> {
	Exact {
		partition: Vec<u8>,
		rest: &'a [u8],
	},
	StartOf(Vec<u8>),
}

pub fn partition_edge(bytes: &[u8]) -> PartitionEdge<'_> {
	let mut partition = Vec::new();
	let mut at = 0;
	loop {
		let Some(&byte) = bytes.get(at) else {
			return PartitionEdge::StartOf(partition);
		};
		if byte != SORT_RUN_MARKER {
			partition.push(byte);
			at += 1;
			continue;
		}
		match bytes.get(at + 1) {
			None => return PartitionEdge::StartOf(partition),
			Some(&SORT_RUN_END) => {
				return PartitionEdge::Exact {
					partition,
					rest: &bytes[at + 2..],
				};
			}
			Some(&SORT_RUN_ZERO) => {
				partition.push(0x00);
				at += 2;
			}
			Some(_) => {
				partition.push(0x00);
				return PartitionEdge::StartOf(partition);
			}
		}
	}
}

pub fn partition_field(partition: &Partition) -> OwnedField {
	Field::RawAsc(RawEncoding::SortRun, Cow::Owned(partition.as_bytes().to_vec()))
}

pub fn partition_span_range(kind: KeyTag, object: ObjectId, span: &PartitionSpan) -> TaggedKeyBoundRange {
	let edge = |partition: &Partition| {
		TaggedKeyBound::prefix(kind, object_fields(object).into_iter().chain([partition_field(partition)]))
	};
	let end = match &span.end {
		Some(end) => edge(end),
		None => TaggedKeyBound::prefix_end(kind, object_fields(object)),
	};
	TaggedKeyBoundRange {
		start: Bound::Included(edge(&span.start)),
		end: Bound::Excluded(end),
	}
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests;

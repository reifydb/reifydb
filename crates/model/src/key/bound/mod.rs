// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, ops::Bound};

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use smallvec::SmallVec;

use crate::{
	interface::catalog::object::ObjectId,
	key::{
		any::{
			TaggedKey,
			field::{Field, KeyFields, RawEncoding, Width},
		},
		tag::KeyTag,
	},
};

pub type OwnedField = Field<'static>;

pub fn object_fields(object: ObjectId) -> [OwnedField; 2] {
	[Field::UAsc(Width::U8, object.type_tag() as u128), Field::UDesc(Width::U64, object.as_u64() as u128)]
}

fn names_storage_zero(kind: KeyTag, fields: impl IntoIterator<Item = OwnedField>) -> bool {
	let names_storage = matches!(
		kind,
		KeyTag::Row
			| KeyTag::SeriesRow | KeyTag::PartitionedRow
			| KeyTag::PartitionedSeriesRow
			| KeyTag::SortedViewRow
			| KeyTag::PartitionedSortedViewRow
			| KeyTag::RingBufferMetadata
			| KeyTag::Partition | KeyTag::IndexEntry
	);
	names_storage && matches!(fields.into_iter().nth(1), Some(Field::UDesc(Width::U64, 0)))
}

#[derive(Debug, Clone)]
pub enum TaggedKeyBound {
	Kind(KeyTag),
	KindEnd(KeyTag),
	Prefix(KeyTag, SmallVec<[OwnedField; 6]>),
	PrefixEnd(KeyTag, SmallVec<[OwnedField; 6]>),
	Key(TaggedKey),
}

impl TaggedKeyBound {
	pub fn prefix(kind: KeyTag, fields: impl IntoIterator<Item = OwnedField>) -> Self {
		TaggedKeyBound::Prefix(kind, fields.into_iter().collect())
	}

	pub fn prefix_end(kind: KeyTag, fields: impl IntoIterator<Item = OwnedField>) -> Self {
		TaggedKeyBound::PrefixEnd(kind, fields.into_iter().collect())
	}

	fn kind_byte(&self) -> u8 {
		match self {
			TaggedKeyBound::Kind(kind)
			| TaggedKeyBound::Prefix(kind, _)
			| TaggedKeyBound::PrefixEnd(kind, _) => *kind as u8,
			TaggedKeyBound::KindEnd(kind) => (*kind as u8).wrapping_sub(1),
			TaggedKeyBound::Key(key) => key.kind() as u8,
		}
	}

	fn sorts_after_its_extensions(&self) -> bool {
		matches!(self, Self::PrefixEnd(..))
	}

	pub fn encode(&self) -> EncodedKey {
		if let TaggedKeyBound::Key(key) = self {
			return key.encode();
		}
		let mut out = vec![!self.kind_byte()];
		for field in self.bound_fields().iter() {
			field.encode(&mut out);
		}
		if self.sorts_after_its_extensions() {
			match out.iter().rposition(|byte| *byte != 0xff) {
				Some(last) => {
					match last > 0 && self.holds_only_fixed_width_numbers() {
						true => out[last + 1..].fill(0),
						false => out.truncate(last + 1),
					}
					out[last] += 1;
				}
				None => out.clear(),
			}
		}
		EncodedKey::new(out)
	}

	fn holds_only_fixed_width_numbers(&self) -> bool {
		self.bound_fields().iter().all(Field::is_fixed_width_number)
	}

	fn bound_fields(&self) -> SmallVec<[Field<'_>; 6]> {
		match self {
			TaggedKeyBound::Kind(_) | TaggedKeyBound::KindEnd(_) => SmallVec::new(),
			TaggedKeyBound::Prefix(_, fields) | TaggedKeyBound::PrefixEnd(_, fields) => {
				fields.iter().cloned().collect()
			}
			TaggedKeyBound::Key(key) => key.fields(),
		}
	}

	fn compare_fields(&self, other: &Self) -> Ordering {
		let left_fields = self.bound_fields();
		let right_fields = other.bound_fields();
		let left = without_empty_raw_tail(&left_fields);
		let right = without_empty_raw_tail(&right_fields);
		for (left_field, right_field) in left.iter().zip(right.iter()) {
			let ordering = left_field.cmp(right_field);
			if ordering != Ordering::Equal {
				return ordering;
			}
		}
		left.len().cmp(&right.len())
	}
}

fn without_empty_raw_tail<'a, 'f>(fields: &'a [Field<'f>]) -> &'a [Field<'f>] {
	match fields.split_last() {
		Some((Field::RawAsc(RawEncoding::Verbatim, tail), rest)) if tail.is_empty() => rest,
		_ => fields,
	}
}

impl Ord for TaggedKeyBound {
	fn cmp(&self, other: &Self) -> Ordering {
		if self.sorts_after_its_extensions() || other.sorts_after_its_extensions() {
			return self.encode().as_slice().cmp(other.encode().as_slice());
		}
		if let (TaggedKeyBound::Key(left), TaggedKeyBound::Key(right)) = (self, other) {
			return left.cmp(right);
		}
		other.kind_byte().cmp(&self.kind_byte()).then_with(|| self.compare_fields(other))
	}
}

impl PartialOrd for TaggedKeyBound {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl PartialEq for TaggedKeyBound {
	fn eq(&self, other: &Self) -> bool {
		self.cmp(other) == Ordering::Equal
	}
}

impl Eq for TaggedKeyBound {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaggedKeyBoundRange {
	pub start: Bound<TaggedKeyBound>,
	pub end: Bound<TaggedKeyBound>,
}

impl TaggedKeyBoundRange {
	pub fn start_end(start: TaggedKeyBound, end: TaggedKeyBound) -> Self {
		Self {
			start: Bound::Included(start),
			end: Bound::Included(end),
		}
	}

	pub fn prefix(kind: KeyTag, fields: impl IntoIterator<Item = OwnedField> + Clone) -> Self {
		assert!(
			!names_storage_zero(kind, fields.clone()),
			"a key range of storage 0 cannot be built for {kind:?}: no object may have id 0"
		);
		Self {
			start: Bound::Included(TaggedKeyBound::prefix(kind, fields.clone())),
			end: Bound::Excluded(TaggedKeyBound::prefix_end(kind, fields)),
		}
	}

	pub fn numbers(kind: KeyTag, first: u64, last: u64) -> Self {
		let field = |number: u64| [Field::UDesc(Width::U64, number as u128)];
		Self {
			start: Bound::Included(TaggedKeyBound::prefix(kind, field(last))),
			end: Bound::Excluded(TaggedKeyBound::prefix_end(kind, field(first))),
		}
	}

	pub fn kind(kind: KeyTag) -> Self {
		Self::start_end(TaggedKeyBound::Kind(kind), TaggedKeyBound::KindEnd(kind))
	}

	pub fn resume_after(self, last: Option<&TaggedKey>) -> Self {
		match last {
			Some(last) => Self {
				start: Bound::Excluded(TaggedKeyBound::Key(last.clone())),
				end: self.end,
			},
			None => self,
		}
	}

	pub fn resume_before(self, last: Option<&TaggedKey>) -> Self {
		match last {
			Some(last) => Self {
				start: self.start,
				end: Bound::Excluded(TaggedKeyBound::Key(last.clone())),
			},
			None => self,
		}
	}

	pub fn empty(kind: KeyTag) -> Self {
		Self {
			start: Bound::Excluded(TaggedKeyBound::Kind(kind)),
			end: Bound::Excluded(TaggedKeyBound::Kind(kind)),
		}
	}

	pub fn all() -> Self {
		Self {
			start: Bound::Unbounded,
			end: Bound::Unbounded,
		}
	}

	pub fn contains(&self, bound: &TaggedKeyBound) -> bool {
		let after_start = match &self.start {
			Bound::Unbounded => true,
			Bound::Included(start) => bound >= start,
			Bound::Excluded(start) => bound > start,
		};
		let before_end = match &self.end {
			Bound::Unbounded => true,
			Bound::Included(end) => bound <= end,
			Bound::Excluded(end) => bound < end,
		};
		after_start && before_end
	}

	pub fn encode(&self) -> EncodedKeyRange {
		EncodedKeyRange::new(encode_bound(&self.start), encode_bound(&self.end))
	}
}

fn encode_bound(bound: &Bound<TaggedKeyBound>) -> Bound<EncodedKey> {
	match bound {
		Bound::Unbounded => Bound::Unbounded,
		Bound::Included(key) => Bound::Included(key.encode()),
		Bound::Excluded(key) => {
			let encoded = key.encode();
			if encoded.is_empty() {
				return Bound::Unbounded;
			}
			Bound::Excluded(encoded)
		}
	}
}

impl From<TaggedKey> for TaggedKeyBound {
	fn from(key: TaggedKey) -> Self {
		TaggedKeyBound::Key(key)
	}
}

#[cfg(test)]
mod tests;

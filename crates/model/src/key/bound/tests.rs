// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::{
	encoded::{EncodedKey, EncodedKeyRange},
	serializer::KeySerializer,
};
use reifydb_value::value::row_number::RowNumber;

use super::{OwnedField, TaggedKeyBound, TaggedKeyBoundRange, object_fields};
use crate::{
	interface::catalog::{id::object::TableId, object::ObjectId, storage::StorageId},
	key::{
		any::{
			TaggedKey,
			field::{Field, Width},
		},
		catalog::{KeySerializerCatalogExt, dictionary::DictionaryKey, object::TableKey},
		row::RowKey,
		tag::KeyTag,
	},
};

fn rows() -> Vec<(TaggedKey, EncodedKey)> {
	let mut out = Vec::new();
	for storage in [1u64, 2, 3] {
		for row in [1u64, 2, u64::MAX] {
			let key = RowKey {
				storage: StorageId::table(TableId::persistent(storage)),
				row: RowNumber(row),
			};
			let encoded = key.encode();
			out.push((TaggedKey::from(key), encoded));
		}
	}
	for table in [1u64, 2] {
		let key = TableKey {
			table: TableId::persistent(table),
		};
		let encoded = key.encode();
		out.push((TaggedKey::from(key), encoded));
	}
	out
}

fn storage_start(storage: StorageId) -> TaggedKeyBound {
	TaggedKeyBound::prefix(
		KeyTag::Row,
		[
			OwnedField::UAsc(Width::U8, ObjectId::from(storage).type_tag() as u128),
			Field::UDesc(Width::U64, ObjectId::from(storage).as_u64() as u128),
		],
	)
}

fn storage_end(storage: StorageId) -> TaggedKeyBound {
	let previous = ObjectId::from(storage).prev();
	TaggedKeyBound::prefix(
		KeyTag::Row,
		[
			OwnedField::UAsc(Width::U8, previous.type_tag() as u128),
			Field::UDesc(Width::U64, previous.as_u64() as u128),
		],
	)
}

#[test]
fn a_typed_key_bound_orders_exactly_like_its_encoding() {
	let probes = rows();
	for (left, left_bytes) in &probes {
		for (right, right_bytes) in &probes {
			assert_eq!(
				TaggedKeyBound::Key(left.clone()).cmp(&TaggedKeyBound::Key(right.clone())),
				left_bytes.cmp(right_bytes),
				"{left:?} vs {right:?}"
			);
		}
	}
}

#[test]
fn a_storage_prefix_selects_the_same_rows_as_the_encoded_range() {
	for storage in [1u64, 2, 3] {
		let storage = StorageId::table(TableId::persistent(storage));
		let byte_start = RowKey::storage_start(storage);
		let byte_end = RowKey::storage_end(storage);
		let typed_start = storage_start(storage);
		let typed_end = storage_end(storage);

		let probes = rows();
		let by_bytes: Vec<&TaggedKey> = probes
			.iter()
			.filter(|(_, bytes)| *bytes >= byte_start && *bytes <= byte_end)
			.map(|(key, _)| key)
			.collect();
		let by_typed: Vec<&TaggedKey> = probes
			.iter()
			.filter(|(key, _)| {
				let bound = TaggedKeyBound::Key((*key).clone());
				bound >= typed_start && bound <= typed_end
			})
			.map(|(key, _)| key)
			.collect();

		assert!(!by_bytes.is_empty(), "storage {storage:?} selected nothing by bytes");
		assert_eq!(by_bytes, by_typed, "storage {storage:?}");
	}
}

#[test]
fn a_field_prefix_bound_encodes_to_the_bytes_its_byte_producer_writes() {
	for storage in [1u64, 2, u64::MAX] {
		let storage = StorageId::table(TableId::persistent(storage));
		assert_eq!(storage_start(storage).encode(), RowKey::storage_start(storage), "{storage:?}");
		assert_eq!(storage_end(storage).encode(), RowKey::storage_end(storage), "{storage:?}");
	}
}

#[test]
fn a_kind_span_bound_encodes_the_kind_byte_and_its_predecessor() {
	let mut start = KeySerializer::with_capacity(1);
	start.extend_u8(DictionaryKey::TAG as u8);
	let mut end = KeySerializer::with_capacity(1);
	end.extend_u8(DictionaryKey::TAG as u8 - 1);

	assert_eq!(TaggedKeyBound::Kind(KeyTag::Dictionary).encode(), start.to_encoded_key());
	assert_eq!(TaggedKeyBound::KindEnd(KeyTag::Dictionary).encode(), end.to_encoded_key());
}

fn storage_fields(storage: StorageId) -> Vec<OwnedField> {
	object_fields(ObjectId::from(storage)).to_vec()
}

#[test]
fn the_object_id_field_pair_encodes_to_what_extend_object_id_writes() {
	for storage in [0u64, 1, 255, u64::MAX] {
		let object = ObjectId::from(StorageId::table(TableId::persistent(storage)));
		let mut replayed = Vec::new();
		for field in object_fields(object) {
			field.encode(&mut replayed);
		}
		let mut expected = KeySerializer::with_capacity(9);
		expected.extend_object_id(object);
		assert_eq!(replayed.as_slice(), expected.to_encoded_key().as_slice(), "{object:?}");
	}
}

#[test]
fn a_field_prefix_range_encodes_to_the_span_the_byte_prefix_helper_computes() {
	for storage in [1u64, 2, 255, u64::MAX] {
		let storage = StorageId::table(TableId::persistent(storage));
		let typed = TaggedKeyBoundRange::prefix(KeyTag::Row, storage_fields(storage));
		let bytes = EncodedKeyRange::prefix(RowKey::storage_start(storage).as_slice());
		let encoded = typed.encode();
		assert_eq!(encoded.start, bytes.start, "{storage:?} start");
		assert_eq!(encoded.end, bytes.end, "{storage:?} end");
	}
}

#[test]
fn a_prefix_range_selects_the_same_keys_typed_as_it_does_encoded() {
	for storage in [1u64, 2, 3] {
		let storage = StorageId::table(TableId::persistent(storage));
		let typed = TaggedKeyBoundRange::prefix(KeyTag::Row, storage_fields(storage));
		let bytes = EncodedKeyRange::prefix(RowKey::storage_start(storage).as_slice());
		let (Bound::Included(typed_start), Bound::Excluded(typed_end)) =
			(typed.start.clone(), typed.end.clone())
		else {
			panic!("a field prefix range is expected to be included-excluded");
		};

		let probes = rows();
		let by_bytes: Vec<&TaggedKey> =
			probes.iter().filter(|(_, encoded)| contains(&bytes, encoded)).map(|(key, _)| key).collect();
		let by_typed: Vec<&TaggedKey> = probes
			.iter()
			.filter(|(key, _)| {
				let bound = TaggedKeyBound::Key((*key).clone());
				bound >= typed_start && bound < typed_end
			})
			.map(|(key, _)| key)
			.collect();

		assert!(!by_bytes.is_empty(), "storage {storage:?} selected nothing by bytes");
		assert_eq!(by_bytes, by_typed, "storage {storage:?}");
	}
}

fn contains(range: &EncodedKeyRange, key: &EncodedKey) -> bool {
	let after_start = match &range.start {
		Bound::Unbounded => true,
		Bound::Included(start) => key >= start,
		Bound::Excluded(start) => key > start,
	};
	let before_end = match &range.end {
		Bound::Unbounded => true,
		Bound::Included(end) => key <= end,
		Bound::Excluded(end) => key < end,
	};
	after_start && before_end
}

fn mixed_bounds() -> Vec<TaggedKeyBound> {
	let mut out = vec![
		TaggedKeyBound::Kind(KeyTag::Row),
		TaggedKeyBound::KindEnd(KeyTag::Row),
		TaggedKeyBound::Kind(KeyTag::Table),
		TaggedKeyBound::KindEnd(KeyTag::Table),
	];
	for storage in [1u64, 2, 3] {
		let storage = StorageId::table(TableId::persistent(storage));
		out.push(TaggedKeyBound::prefix(KeyTag::Row, storage_fields(storage)));
		out.push(TaggedKeyBound::prefix_end(KeyTag::Row, storage_fields(storage)));
	}
	out.extend(rows().into_iter().map(|(key, _)| TaggedKeyBound::Key(key)));
	out
}

#[test]
fn ordering_over_every_bound_shape_is_a_total_order() {
	let bounds = mixed_bounds();
	for left in &bounds {
		for right in &bounds {
			assert_eq!(
				left.cmp(right),
				right.cmp(left).reverse(),
				"antisymmetry broken\n  left  = {left:?}\n  right = {right:?}"
			);
		}
	}
	for left in &bounds {
		for middle in &bounds {
			for right in &bounds {
				if left <= middle && middle <= right {
					assert!(
						left <= right,
						"transitivity broken\n  {left:?}\n  {middle:?}\n  {right:?}"
					);
				}
			}
		}
	}
}

#[test]
fn a_prefix_end_sorts_above_every_key_that_extends_its_prefix() {
	for storage in [1u64, 2, 3] {
		let storage = StorageId::table(TableId::persistent(storage));
		let end = TaggedKeyBound::prefix_end(KeyTag::Row, storage_fields(storage));
		let start = TaggedKeyBound::prefix(KeyTag::Row, storage_fields(storage));
		let mut extensions = 0;
		for (key, _) in rows() {
			let bound = TaggedKeyBound::Key(key.clone());
			if bound >= start && bound < end {
				extensions += 1;
				assert!(end > bound, "{end:?} must sort above {bound:?}");
				assert!(bound < end, "{bound:?} must sort below {end:?}");
			}
		}
		assert!(extensions > 0, "storage {storage:?} has no extension to compare against");
	}
}

#[test]
fn a_kind_range_brackets_the_whole_kind_inclusively() {
	let mut start = KeySerializer::with_capacity(1);
	start.extend_u8(DictionaryKey::TAG as u8);
	let mut end = KeySerializer::with_capacity(1);
	end.extend_u8(DictionaryKey::TAG as u8 - 1);

	let encoded = TaggedKeyBoundRange::kind(KeyTag::Dictionary).encode();
	assert_eq!(encoded.start, Bound::Included(start.to_encoded_key()));
	assert_eq!(encoded.end, Bound::Included(end.to_encoded_key()));
}

#[test]
fn a_kind_span_brackets_every_key_of_that_kind_and_nothing_else() {
	let start = TaggedKeyBound::Kind(KeyTag::Row);
	let end = TaggedKeyBound::KindEnd(KeyTag::Row);
	assert!(start < end, "the kind span must not be empty");
	for (key, _) in rows() {
		let bound = TaggedKeyBound::Key(key.clone());
		let inside = bound >= start && bound <= end;
		assert_eq!(inside, key.kind() == KeyTag::Row, "{key:?}");
	}
}

use std::borrow::Cow;

use smallvec::smallvec;

use super::*;
use crate::{
	interface::catalog::id::index::IndexId,
	key::{
		any::field::{ByteEncoding, RawEncoding},
		catalog::index::IndexEntryKey,
	},
	value::index::encoded::EncodedIndexKey,
};

fn table() -> ObjectId {
	ObjectId::Table(TableId::persistent(1))
}

fn index() -> IndexId {
	IndexId::primary(1u64)
}

fn entry(tail: &str) -> TaggedKeyBound {
	let mut serializer = KeySerializer::new();
	serializer.extend_str(tail);
	TaggedKeyBound::Key(
		IndexEntryKey::new(table(), index(), EncodedIndexKey::new(serializer.finish().as_slice())).into(),
	)
}

fn tail_prefix(byte: u8) -> SmallVec<[OwnedField; 6]> {
	object_fields(table())
		.into_iter()
		.chain([
			Field::UAsc(Width::U8, 1),
			Field::UDesc(Width::U64, index().as_u64() as u128),
			Field::RawAsc(RawEncoding::Verbatim, Cow::Owned(vec![!byte])),
		])
		.collect()
}

fn probes() -> Vec<TaggedKeyBound> {
	vec![
		TaggedKeyBound::Kind(KeyTag::IndexEntry),
		TaggedKeyBound::Prefix(KeyTag::IndexEntry, tail_prefix(b'a')),
		TaggedKeyBound::PrefixEnd(KeyTag::IndexEntry, tail_prefix(b'a')),
		TaggedKeyBound::Prefix(KeyTag::IndexEntry, tail_prefix(b'b')),
		TaggedKeyBound::PrefixEnd(KeyTag::IndexEntry, tail_prefix(b'b')),
		entry("a"),
		entry("a1"),
		entry("a3"),
		entry("aa"),
		entry("az"),
		entry("b"),
		entry("b1"),
		entry("b2"),
		entry("c1"),
		TaggedKeyBound::Prefix(
			KeyTag::IndexEntry,
			object_fields(table()).into_iter().collect::<SmallVec<[OwnedField; 6]>>(),
		),
		TaggedKeyBound::PrefixEnd(
			KeyTag::IndexEntry,
			object_fields(table()).into_iter().collect::<SmallVec<[OwnedField; 6]>>(),
		),
		TaggedKeyBound::Prefix(
			KeyTag::IndexEntry,
			smallvec![Field::BytesDesc(ByteEncoding::Fixed, Cow::Owned(vec![7, 7]))],
		),
	]
}

#[test]
fn a_bound_orders_against_a_key_the_way_their_bytes_do() {
	let probes = probes();
	for left in &probes {
		for right in &probes {
			if !matches!(left, TaggedKeyBound::Key(_)) && !matches!(right, TaggedKeyBound::Key(_)) {
				continue;
			}
			let left_bytes = left.encode();
			let right_bytes = right.encode();
			assert_eq!(
				left.cmp(right),
				left_bytes.as_slice().cmp(right_bytes.as_slice()),
				"bound order disagrees with encoded order\n  a = {left:?}\n  b = \
				 {right:?}\n  a bytes = {:02x?}\n  b bytes = {:02x?}",
				left_bytes.as_slice(),
				right_bytes.as_slice()
			);
		}
	}
}

#[test]
fn every_bound_pair_spans_the_same_keys_typed_as_it_does_encoded() {
	let probes = probes();
	let keys: Vec<&TaggedKeyBound> =
		probes.iter().filter(|bound| matches!(bound, TaggedKeyBound::Key(_))).collect();

	for start in &probes {
		for end in &probes {
			let typed_start = Bound::Included(start.clone());
			let typed_end = Bound::Excluded(end.clone());
			let raw_start = Bound::Included(start.encode());
			let raw_end = Bound::Excluded(end.encode());

			for probe in &keys {
				let bytes = probe.encode();
				assert_eq!(
					bound_order_contains(&typed_start, &typed_end, probe),
					contains_bytes(&raw_start, &raw_end, &bytes),
					"typed and encoded spans disagree\n  start = {start:?}\n  end \
					 = {end:?}\n  key = {probe:?}"
				);
			}
		}
	}
}

#[test]
fn a_prefix_range_contains_exactly_the_keys_its_encoded_form_contains() {
	let range = IndexEntryKey::key_prefix_range(table(), index(), &[!b'a']);
	let encoded = range.encode();

	for tail in ["a", "a1", "a3", "aa", "az", "b", "b1", "c1"] {
		let bound = entry(tail);
		let TaggedKeyBound::Key(key) = &bound else {
			unreachable!("entry builds a Key bound");
		};
		let bytes = key.encode();

		let typed = bound_order_contains(&range.start, &range.end, &bound);
		let raw = contains_bytes(&encoded.start, &encoded.end, &bytes);

		assert_eq!(typed, raw, "typed and encoded containment disagree for tail {tail}");
		assert_eq!(typed, tail.starts_with('a'), "wrong containment verdict for tail {tail}");
	}
}

fn bound_order_contains(start: &Bound<TaggedKeyBound>, end: &Bound<TaggedKeyBound>, probe: &TaggedKeyBound) -> bool {
	let lower = match start {
		Bound::Included(bound) => probe >= bound,
		Bound::Excluded(bound) => probe > bound,
		Bound::Unbounded => true,
	};
	let upper = match end {
		Bound::Included(bound) => probe <= bound,
		Bound::Excluded(bound) => probe < bound,
		Bound::Unbounded => true,
	};
	lower && upper
}

fn contains_bytes(start: &Bound<EncodedKey>, end: &Bound<EncodedKey>, probe: &EncodedKey) -> bool {
	let lower = match start {
		Bound::Included(key) => probe >= key,
		Bound::Excluded(key) => probe > key,
		Bound::Unbounded => true,
	};
	let upper = match end {
		Bound::Included(key) => probe <= key,
		Bound::Excluded(key) => probe < key,
		Bound::Unbounded => true,
	};
	lower && upper
}

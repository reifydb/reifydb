// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{borrow::Cow, ops::Bound};

use reifydb_codec::key::{
	deserializer::KeyDeserializer,
	encode_u8,
	encoded::{EncodedKey, EncodedKeyRange},
	serializer::KeySerializer,
};

use crate::{
	interface::catalog::flow::OperatorId,
	key::{
		any::field::{ByteEncoding, Field, Width},
		bound::{TaggedKeyBound, TaggedKeyBoundRange},
		operator::{
			keyspace::root::{CustomManagedSuffix, CustomUnmanagedSuffix, NodeCounter, NodeCounterKey},
			state::{
				GroupStateKey, KeyspaceId, ManagedKey, OperatorStateKey, UnmanagedKey, group::GroupId,
				group_inner_prefix, mask::KeyspaceMask,
			},
		},
		tag::KeyTag,
		typed::direction::Asc,
	},
	state::typed::{SuffixBytes, typed_key},
};

pub const NODE_PREFIX_LEN: usize = 9;
pub const KEYSPACE_INNER_PREFIX_LEN: usize = GroupId::WIDTH + size_of::<u8>();
pub const NODE_GROUP_PREFIX_LEN: usize = NODE_PREFIX_LEN + GroupId::WIDTH;

fn keyspace_inner_prefix(group: GroupId, keyspace: KeyspaceId) -> Vec<u8> {
	let mut prefix = group_inner_prefix(group);
	prefix.push(encode_u8(keyspace.0));
	prefix
}

pub fn group_inner_range(group: GroupId) -> EncodedKeyRange {
	EncodedKeyRange::prefix(&group_inner_prefix(group))
}

pub fn keyspace_inner_range(group: GroupId, keyspace: KeyspaceId) -> EncodedKeyRange {
	EncodedKeyRange::prefix(&keyspace_inner_prefix(group, keyspace))
}

pub fn ranges_of(groups: &[GroupId], mask: KeyspaceMask) -> Vec<EncodedKeyRange> {
	let mut ordered = groups.to_vec();
	ordered.sort_by_key(|group| group_inner_prefix(*group));
	ordered.dedup();
	let mut keyspaces = mask.held();
	keyspaces.reverse();
	let mut ranges = Vec::new();
	for group in ordered {
		for run in keyspaces.chunk_by(|high, low| high.0 == low.0 + 1) {
			let (Some(first), Some(last)) = (run.first(), run.last()) else {
				continue;
			};
			ranges.push(EncodedKeyRange::new(
				keyspace_inner_range(group, *first).start,
				keyspace_inner_range(group, *last).end,
			));
		}
	}
	ranges
}

pub type KeyspaceInnerRangeSplit = (GroupId, KeyspaceId, Bound<Vec<u8>>, Bound<Vec<u8>>);

pub fn keyspace_inner_range_split(range: &EncodedKeyRange) -> Option<KeyspaceInnerRangeSplit> {
	let (group, keyspace, start) = match &range.start {
		Bound::Included(key) => {
			let (group, keyspace, suffix) = OperatorStateKey::decode_inner(key.as_slice())?;
			(group, keyspace, Bound::Included(suffix.to_vec()))
		}
		Bound::Excluded(key) => {
			let (group, keyspace, suffix) = OperatorStateKey::decode_inner(key.as_slice())?;
			(group, keyspace, Bound::Excluded(suffix.to_vec()))
		}
		Bound::Unbounded => return None,
	};
	let whole = EncodedKeyRange::prefix(&keyspace_inner_prefix(group, keyspace));
	let end = if range.end == whole.end {
		Bound::Unbounded
	} else {
		match &range.end {
			Bound::Included(key) => match OperatorStateKey::decode_inner(key.as_slice())? {
				(g, k, suffix) if g == group && k == keyspace => Bound::Included(suffix.to_vec()),
				_ => return None,
			},
			Bound::Excluded(key) => match OperatorStateKey::decode_inner(key.as_slice())? {
				(g, k, suffix) if g == group && k == keyspace => Bound::Excluded(suffix.to_vec()),
				_ => return None,
			},
			Bound::Unbounded => return None,
		}
	};
	Some((group, keyspace, start, end))
}

pub fn group_inner_range_split(range: &EncodedKeyRange) -> Option<GroupId> {
	let key = match &range.start {
		Bound::Included(key) | Bound::Excluded(key) => key,
		Bound::Unbounded => return None,
	};
	let group = GroupId::from_bytes(KeyDeserializer::from_bytes(key.as_slice()).read_fixed().ok()?);
	for candidate in [group_inner_range(group), group_data_inner_range(group), group_identity_inner_range(group)] {
		if range.start == candidate.start && range.end == candidate.end {
			return Some(group);
		}
	}
	None
}

pub fn unmanaged_key_in(group: GroupId, id: &[u8]) -> Option<UnmanagedKey> {
	CustomUnmanagedSuffix::of(id).map(|key| {
		UnmanagedKey(OperatorStateKey::inner_encoded(
			group,
			KeyspaceId::CUSTOM_UNMANAGED,
			key.to_suffix_bytes(),
		))
	})
}

pub fn unmanaged_key(id: &[u8]) -> Option<UnmanagedKey> {
	unmanaged_key_in(GroupId::ROOT, id)
}

pub fn managed_key_in(group: GroupId, id: &[u8]) -> Option<ManagedKey> {
	CustomManagedSuffix::of(id).map(|key| {
		ManagedKey(OperatorStateKey::inner_encoded(group, KeyspaceId::CUSTOM_MANAGED, key.to_suffix_bytes()))
	})
}

pub fn row_number_counter_key() -> GroupStateKey {
	typed_key::<NodeCounter>(
		GroupId::ROOT,
		&NodeCounterKey {
			kind: Asc(0),
		},
	)
}

pub fn group_data_inner_range(group: GroupId) -> EncodedKeyRange {
	let prefix = group_inner_prefix(group);
	let mut start = prefix.clone();
	start.push(encode_u8(KeyspaceId::HIGHEST_DATA));
	EncodedKeyRange::new(Bound::Included(EncodedKey::new(start)), EncodedKeyRange::prefix(&prefix).end)
}

pub fn group_identity_inner_range(group: GroupId) -> EncodedKeyRange {
	let prefix = group_inner_prefix(group);
	let mut end = prefix.clone();
	end.push(encode_u8(KeyspaceId::HIGHEST_DATA));
	EncodedKeyRange::new(Bound::Included(EncodedKey::new(prefix)), Bound::Excluded(EncodedKey::new(end)))
}

pub fn extend_node_prefix(serializer: &mut KeySerializer, operator: OperatorId) {
	serializer.extend_u8(KeyTag::OperatorState as u8).extend_u64(operator.0);
}

pub fn node_prefix(operator: OperatorId) -> Vec<u8> {
	let mut serializer = KeySerializer::with_capacity(NODE_PREFIX_LEN);
	extend_node_prefix(&mut serializer, operator);
	serializer.finish().as_ref().to_vec()
}

pub fn inner_range(range: &TaggedKeyBoundRange) -> Option<(OperatorId, EncodedKeyRange)> {
	let encoded = range.encode();
	let start_key = match encoded.start.as_ref() {
		Bound::Included(key) | Bound::Excluded(key) => key,
		Bound::Unbounded => return None,
	};
	let (operator, _) = OperatorStateKey::decode_operator(start_key)?;
	let prefix = node_prefix(operator);
	let strip = |bound: Bound<&EncodedKey>| match bound {
		Bound::Included(key) if key.as_slice().starts_with(&prefix) => {
			Bound::Included(EncodedKey::new(&key.as_slice()[prefix.len()..]))
		}
		Bound::Excluded(key) if key.as_slice().starts_with(&prefix) => {
			Bound::Excluded(EncodedKey::new(&key.as_slice()[prefix.len()..]))
		}
		_ => Bound::Unbounded,
	};
	Some((operator, EncodedKeyRange::new(strip(encoded.start.as_ref()), strip(encoded.end.as_ref()))))
}

pub fn node_range(operator: OperatorId) -> TaggedKeyBoundRange {
	TaggedKeyBoundRange::prefix(KeyTag::OperatorState, [Field::UDesc(Width::U64, operator.0 as u128)])
}

pub fn group_range(operator: OperatorId, group: GroupId) -> TaggedKeyBoundRange {
	TaggedKeyBoundRange::prefix(
		KeyTag::OperatorState,
		[
			Field::UDesc(Width::U64, operator.0 as u128),
			Field::BytesDesc(ByteEncoding::Fixed, Cow::Owned(group.as_bytes().to_vec())),
		],
	)
}

pub fn keyspace_range(operator: OperatorId, group: GroupId, keyspace: KeyspaceId) -> TaggedKeyBoundRange {
	TaggedKeyBoundRange::prefix(
		KeyTag::OperatorState,
		[
			Field::UDesc(Width::U64, operator.0 as u128),
			Field::BytesDesc(ByteEncoding::Fixed, Cow::Owned(group.as_bytes().to_vec())),
			Field::UDesc(Width::U8, keyspace.0 as u128),
		],
	)
}

pub fn group_data_range(operator: OperatorId, group: GroupId) -> TaggedKeyBoundRange {
	TaggedKeyBoundRange {
		start: Bound::Included(TaggedKeyBound::prefix(
			KeyTag::OperatorState,
			[
				Field::UDesc(Width::U64, operator.0 as u128),
				Field::BytesDesc(ByteEncoding::Fixed, Cow::Owned(group.as_bytes().to_vec())),
				Field::UDesc(Width::U8, KeyspaceId::HIGHEST_DATA as u128),
			],
		)),
		end: Bound::Excluded(TaggedKeyBound::prefix_end(
			KeyTag::OperatorState,
			[
				Field::UDesc(Width::U64, operator.0 as u128),
				Field::BytesDesc(ByteEncoding::Fixed, Cow::Owned(group.as_bytes().to_vec())),
			],
		)),
	}
}

pub fn group_identity_range(operator: OperatorId, group: GroupId) -> TaggedKeyBoundRange {
	TaggedKeyBoundRange {
		start: Bound::Included(TaggedKeyBound::prefix(
			KeyTag::OperatorState,
			[
				Field::UDesc(Width::U64, operator.0 as u128),
				Field::BytesDesc(ByteEncoding::Fixed, Cow::Owned(group.as_bytes().to_vec())),
			],
		)),
		end: Bound::Excluded(TaggedKeyBound::prefix(
			KeyTag::OperatorState,
			[
				Field::UDesc(Width::U64, operator.0 as u128),
				Field::BytesDesc(ByteEncoding::Fixed, Cow::Owned(group.as_bytes().to_vec())),
				Field::UDesc(Width::U8, KeyspaceId::HIGHEST_DATA as u128),
			],
		)),
	}
}

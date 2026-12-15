// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::{encode_u8, encoded::EncodedKey};

use crate::{
	common::OperatorClass,
	interface::catalog::flow::OperatorId,
	key::{
		any::TaggedKey,
		bound::{TaggedKeyBound, TaggedKeyBoundRange},
		operator::{
			keyspace::{KeyspaceVisitor, columns_fixed_width, dispatch},
			state::{
				GroupStateKey, KeyspaceId, ManagedKey, OperatorStateKey, UnmanagedKey,
				group::GroupId,
				mask::{is_class_framed_inner, is_framed_inner},
				range::{group_data_range, group_identity_range, group_range, keyspace_range},
			},
			traits::Keyspace,
		},
		typed::{BoundedKey, layout::KeyLayout},
	},
	state::typed::SuffixBytes,
};
impl GroupStateKey {
	pub fn new(group: GroupId, keyspace: KeyspaceId, suffix: impl AsRef<[u8]>) -> Self {
		OperatorStateKey::inner_encoded(group, keyspace, suffix)
	}

	pub fn root(keyspace: KeyspaceId, suffix: impl AsRef<[u8]>) -> Self {
		Self::new(GroupId::ROOT, keyspace, suffix)
	}

	pub fn from_framed(key: EncodedKey) -> Option<Self> {
		is_framed_inner(key.as_slice()).then_some(Self(key))
	}

	pub fn from_class_framed(class: OperatorClass, key: EncodedKey) -> Option<Self> {
		is_class_framed_inner(class, key.as_slice()).then_some(Self(key))
	}

	pub fn bound_unchecked(key: EncodedKey) -> Self {
		Self(key)
	}

	pub fn as_encoded(&self) -> &EncodedKey {
		&self.0
	}

	pub fn into_encoded(self) -> EncodedKey {
		self.0
	}

	pub fn as_slice(&self) -> &[u8] {
		self.0.as_slice()
	}

	pub fn as_bytes(&self) -> &[u8] {
		self.0.as_bytes()
	}

	pub fn group(&self) -> Option<GroupId> {
		OperatorStateKey::decode_inner(self.0.as_slice()).map(|(group, _, _)| group)
	}

	pub fn keyspace(&self) -> Option<KeyspaceId> {
		let bytes = self.0.as_slice();
		let offset = OperatorStateKey::KEYSPACE_INNER_OFFSET as usize;
		(bytes.len() > offset).then(|| KeyspaceId(encode_u8(bytes[offset])))
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupStateRange {
	Keyspace {
		group: GroupId,
		keyspace: KeyspaceId,
		start: Bound<Vec<u8>>,
		end: Bound<Vec<u8>>,
	},
	Group(GroupId),
	GroupData(GroupId),
	GroupIdentity(GroupId),
}

impl GroupStateRange {
	pub fn for_operator(self, operator: OperatorId) -> TaggedKeyBoundRange {
		match self {
			GroupStateRange::Keyspace {
				group,
				keyspace,
				start,
				end,
			} => {
				let whole = keyspace_range(operator, group, keyspace);
				let at = |suffix: &[u8], edge: SuffixEdge| {
					TaggedKeyBound::Key(TaggedKey::OperatorState(OperatorStateKey::new(
						operator,
						group,
						keyspace,
						suffix_at_edge(keyspace, suffix, edge),
					)))
				};
				let start = match start {
					Bound::Unbounded => whole.start,
					Bound::Included(suffix) => Bound::Included(at(&suffix, SuffixEdge::Low)),
					Bound::Excluded(suffix) => Bound::Excluded(at(&suffix, SuffixEdge::High)),
				};
				let end = match end {
					Bound::Unbounded => whole.end,
					Bound::Included(suffix) => Bound::Included(at(&suffix, SuffixEdge::High)),
					Bound::Excluded(suffix) => Bound::Excluded(at(&suffix, SuffixEdge::Low)),
				};
				TaggedKeyBoundRange {
					start,
					end,
				}
			}
			GroupStateRange::Group(group) => group_range(operator, group),
			GroupStateRange::GroupData(group) => group_data_range(operator, group),
			GroupStateRange::GroupIdentity(group) => group_identity_range(operator, group),
		}
	}
}

impl AsRef<GroupStateKey> for ManagedKey {
	fn as_ref(&self) -> &GroupStateKey {
		&self.0
	}
}

impl From<ManagedKey> for GroupStateKey {
	fn from(key: ManagedKey) -> Self {
		key.0
	}
}

impl AsRef<GroupStateKey> for UnmanagedKey {
	fn as_ref(&self) -> &GroupStateKey {
		&self.0
	}
}

impl From<UnmanagedKey> for GroupStateKey {
	fn from(key: UnmanagedKey) -> Self {
		key.0
	}
}

impl AsRef<[u8]> for GroupStateKey {
	fn as_ref(&self) -> &[u8] {
		self.0.as_slice()
	}
}

impl AsRef<EncodedKey> for GroupStateKey {
	fn as_ref(&self) -> &EncodedKey {
		&self.0
	}
}

pub trait IntoGroupStateKey {
	fn into_group_state_key(self) -> GroupStateKey;
}

impl IntoGroupStateKey for GroupStateKey {
	fn into_group_state_key(self) -> GroupStateKey {
		self
	}
}

enum SuffixEdge {
	Low,
	High,
}

fn suffix_at_edge(keyspace: KeyspaceId, suffix: &[u8], edge: SuffixEdge) -> Vec<u8> {
	struct Pad<'a> {
		suffix: &'a [u8],
		edge: SuffixEdge,
	}

	impl KeyspaceVisitor for Pad<'_> {
		type Output = Vec<u8>;

		fn visit<K: Keyspace>(self) -> Self::Output {
			if columns_fixed_width(<K::Suffix as KeyLayout>::COLUMNS).is_none() {
				let fill = match self.edge {
					SuffixEdge::Low => 0x00,
					SuffixEdge::High => 0xFF,
				};
				return <K::Suffix as SuffixBytes>::from_suffix_prefix(self.suffix, fill)
					.expect("a keyspace range bound must decode as its own keyspace layout")
					.to_suffix_bytes();
			}
			let template = match self.edge {
				SuffixEdge::Low => <K::Suffix as BoundedKey>::low().to_suffix_bytes(),
				SuffixEdge::High => <K::Suffix as KeyLayout>::high().to_suffix_bytes(),
			};
			let mut bytes = self.suffix.to_vec();
			bytes.truncate(template.len());
			bytes.extend_from_slice(&template[bytes.len()..]);
			bytes
		}
	}

	dispatch(
		keyspace,
		Pad {
			suffix,
			edge,
		},
	)
	.unwrap_or_else(|| suffix.to_vec())
}

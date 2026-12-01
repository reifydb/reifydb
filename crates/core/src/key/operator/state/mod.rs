// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	borrow::Cow,
	fmt::{self, Display, Formatter},
	ops::Bound,
};

use reifydb_codec::key::{
	deserializer::KeyDeserializer,
	encode_u8,
	encoded::{EncodedKey, EncodedKeyRange},
	serializer::KeySerializer,
};
use reifydb_macro::KeyCodec;
use reifydb_value::util::hash::{Hash128, xxh3_128};
use serde::{Deserialize, Serialize};

use super::super::KeyTag;
use crate::{
	common::OperatorClass,
	interface::catalog::flow::OperatorId,
	key::{
		any::{ByteEncoding, Field, KeyFields, RawEncoding, TaggedKey, Width},
		bound::{TaggedKeyBound, TaggedKeyBoundRange},
		operator::{
			keyspace::{
				KEYSPACES, KeyspaceVisitor, REGISTERED, dispatch,
				root::{CustomManagedSuffix, CustomUnmanagedSuffix, NodeCounter, NodeCounterKey},
				suffix_width_of,
			},
			traits::Keyspace,
		},
		typed::{BoundedKey, direction::Asc, layout::KeyLayout},
	},
	metrics::heap::HeapSize,
	state::typed::{SuffixBytes, typed_key},
};

#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct GroupId([u8; GroupId::WIDTH]);

impl GroupId {
	pub const WIDTH: usize = 24;

	const HASH_OFFSET: usize = size_of::<u64>();

	const NOT_A_WINDOW: u64 = u64::MAX;

	pub const ROOT: Self = Self([0; Self::WIDTH]);

	pub const FIRST_NON_ROOT: Self = {
		let mut bytes = [0u8; Self::WIDTH];
		bytes[Self::WIDTH - 1] = 1;
		Self(bytes)
	};

	pub const UNKEYED: Self = {
		let mut bytes = [0u8; Self::WIDTH];
		let mut idx = 0;
		while idx < Self::HASH_OFFSET {
			bytes[idx] = u8::MAX;
			idx += 1;
		}
		Self(bytes)
	};

	pub const MIN: Self = Self([u8::MIN; Self::WIDTH]);

	pub const MAX: Self = Self([u8::MAX; Self::WIDTH]);

	pub const fn from_bytes(bytes: [u8; Self::WIDTH]) -> Self {
		Self(bytes)
	}

	pub const fn as_bytes(&self) -> &[u8; Self::WIDTH] {
		&self.0
	}

	pub fn of(key: &EncodedKey) -> Self {
		Self::hashed(xxh3_128(key.as_slice()))
	}

	pub fn hashed(hash: Hash128) -> Self {
		match hash.0 {
			0 => Self::FIRST_NON_ROOT,
			carried => Self::at(Self::NOT_A_WINDOW, carried),
		}
	}

	pub fn window(partition: Hash128, window_id: u64) -> Self {
		assert!(
			window_id != Self::NOT_A_WINDOW,
			"window id {window_id} is the sentinel that marks a group as having no window; a window \
			 minted at it would collide with the join and distinct groups of the same operator"
		);
		Self::at(window_id, partition.0)
	}

	pub fn window_span(window_id: u64) -> (Self, Self) {
		(Self::at(window_id, u128::MIN), Self::at(window_id, u128::MAX))
	}

	pub fn window_id(&self) -> Option<u64> {
		let mut leading = [0u8; size_of::<u64>()];
		leading.copy_from_slice(&self.0[..Self::HASH_OFFSET]);
		match !u64::from_be_bytes(leading) {
			Self::NOT_A_WINDOW => None,
			window_id => Some(window_id),
		}
	}

	pub fn partition(&self) -> Hash128 {
		let mut hash = [0u8; size_of::<u128>()];
		hash.copy_from_slice(&self.0[Self::HASH_OFFSET..]);
		Hash128(u128::from_be_bytes(hash))
	}

	fn at(window_id: u64, hash: u128) -> Self {
		let mut bytes = [0u8; Self::WIDTH];
		bytes[..Self::HASH_OFFSET].copy_from_slice(&(!window_id).to_be_bytes());
		bytes[Self::HASH_OFFSET..].copy_from_slice(&hash.to_be_bytes());
		Self(bytes)
	}

	pub fn is_root(&self) -> bool {
		*self == Self::ROOT
	}

	pub fn successor(&self) -> Option<Self> {
		let mut bytes = self.0;
		for byte in bytes.iter_mut().rev() {
			let (stepped, carried) = byte.overflowing_add(1);
			*byte = stepped;
			if !carried {
				return Some(Self(bytes));
			}
		}
		None
	}

	pub fn predecessor(&self) -> Option<Self> {
		let mut bytes = self.0;
		for byte in bytes.iter_mut().rev() {
			let (stepped, borrowed) = byte.overflowing_sub(1);
			*byte = stepped;
			if !borrowed {
				return Some(Self(bytes));
			}
		}
		None
	}
}

impl Display for GroupId {
	fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), fmt::Error> {
		for byte in self.0 {
			write!(f, "{byte:02x}")?;
		}
		Ok(())
	}
}

impl HeapSize for GroupId {
	fn heap_size(&self) -> usize {
		0
	}
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GroupSet(Vec<GroupId>);

impl GroupSet {
	pub fn new(groups: impl IntoIterator<Item = GroupId>) -> Self {
		let mut groups: Vec<GroupId> = groups.into_iter().filter(|g| !g.is_root()).collect();
		groups.sort_unstable();
		groups.dedup();
		Self(groups)
	}

	pub fn contains(&self, group: GroupId) -> bool {
		self.0.binary_search(&group).is_ok()
	}

	pub fn as_slice(&self) -> &[GroupId] {
		&self.0
	}

	pub fn len(&self) -> usize {
		self.0.len()
	}

	pub fn is_empty(&self) -> bool {
		self.0.is_empty()
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyspaceId(pub u8);

impl KeyspaceId {
	pub const HIGHEST_DATA: u8 = 0x2C;

	pub const NODE_COUNTER: Self = Self(0xFF);

	pub const SOURCE_WATERMARK: Self = Self(0xFE);

	pub const TIMER_WHEEL: Self = Self(0xFD);

	pub const TIMER_INDEX: Self = Self(0xFC);

	pub const JOIN_ROW_MAPPING: Self = Self(0xFB);

	pub const GROUP_ROW_MAPPING: Self = Self(0xFA);

	pub const GUEST_ROW_MAPPING: Self = Self(0xF9);

	pub const ACCUMULATOR: Self = Self(0x00);

	pub const EMIT: Self = Self(0x01);

	pub const ROLLING_AGE_OUT: Self = Self(0x02);

	pub const ROW_INDEX: Self = Self(0x03);

	pub const SESSION: Self = Self(0x04);

	pub const ROLLING_META: Self = Self(0x05);

	pub const ENGINE_META: Self = Self(0x06);

	pub const DISTINCT_ENTRY: Self = Self(0x07);

	pub const WINDOW_META: Self = Self(0x08);

	pub const JOIN_LEFT: Self = Self(0x09);

	pub const JOIN_RIGHT: Self = Self(0x0A);

	pub const JOIN_SCHEMA: Self = Self(0x0B);

	pub const RINGBUFFER_FORWARD: Self = Self(0x0C);

	pub const RINGBUFFER_ENTRY: Self = Self(0x0D);

	pub const GATE_VISIBILITY: Self = Self(0x0E);

	pub const DISTINCT_LAYOUT: Self = Self(0x0F);

	pub const RINGBUFFER_TTL_ARM: Self = Self(0x10);

	pub const SEAL_LEDGER: Self = Self(0x11);

	pub const JOIN_PUBLISHED: Self = Self(0x12);

	pub const JOIN_PIN: Self = Self(0x13);

	pub const RINGBUFFER_META: Self = Self(0x14);

	pub const FORGET_PASS_QUEUE: Self = Self(0x15);

	pub const JOIN_ROW_FORGET: Self = Self(0x16);

	pub const GUEST_ACCUMULATOR: Self = Self(0x17);

	pub const TUMBLING_SEAL: Self = Self(0x18);

	pub const PARTITIONED_RINGBUFFER_ENTRY: Self = Self(0x19);

	pub const PARTITIONED_RINGBUFFER_TTL_ARM: Self = Self(0x1A);

	pub const PARTITIONED_RINGBUFFER_META: Self = Self(0x1B);

	pub const CUSTOM_UNMANAGED: Self = Self(0x1C);

	pub const JOIN_FORGET_DUE: Self = Self(0x1D);

	pub const CUSTOM_MANAGED: Self = Self(0x1E);

	pub const CUSTOM_MANAGED_DUE: Self = Self(0x1F);

	pub const CUSTOM_MANAGED_LATEST: Self = Self(0x20);

	pub const LOOKUP_READ: Self = Self(0x22);

	pub const SESSION_MEMBER: Self = Self(0x23);

	pub const ROLLING_PANE: Self = Self(0x24);

	pub const TAKE_ROW: Self = Self(0x25);

	pub const RINGBUFFER_NEXT_ROW: Self = Self(0x26);

	pub const ROW_TTL_ENTRY: Self = Self(0x27);

	pub const PARTITIONED_ROW_TTL_ENTRY: Self = Self(0x28);

	pub const ROW_TTL_FORWARD: Self = Self(0x29);

	pub const PARTITIONED_ROW_TTL_FORWARD: Self = Self(0x2A);

	pub const ROW_TTL_ARM: Self = Self(0x2B);

	pub const PARTITIONED_ROW_TTL_ARM: Self = Self(0x2C);

	pub fn name(&self) -> Cow<'static, str> {
		match *self {
			Self::NODE_COUNTER => "NODE_COUNTER",
			Self::SOURCE_WATERMARK => "SOURCE_WATERMARK",
			Self::TIMER_WHEEL => "TIMER_WHEEL",
			Self::TIMER_INDEX => "TIMER_INDEX",
			Self::JOIN_ROW_MAPPING => "JOIN_ROW_MAPPING",
			Self::GROUP_ROW_MAPPING => "GROUP_ROW_MAPPING",
			Self::GUEST_ROW_MAPPING => "GUEST_ROW_MAPPING",
			Self::ACCUMULATOR => "ACCUMULATOR",
			Self::EMIT => "EMIT",
			Self::ROLLING_AGE_OUT => "ROLLING_AGE_OUT",
			Self::ROW_INDEX => "ROW_INDEX",
			Self::SESSION => "SESSION",
			Self::ROLLING_META => "ROLLING_META",
			Self::ENGINE_META => "ENGINE_META",
			Self::DISTINCT_ENTRY => "DISTINCT_ENTRY",
			Self::WINDOW_META => "WINDOW_META",
			Self::JOIN_LEFT => "JOIN_LEFT",
			Self::JOIN_RIGHT => "JOIN_RIGHT",
			Self::JOIN_SCHEMA => "JOIN_SCHEMA",
			Self::RINGBUFFER_FORWARD => "RINGBUFFER_FORWARD",
			Self::RINGBUFFER_ENTRY => "RINGBUFFER_ENTRY",
			Self::GATE_VISIBILITY => "GATE_VISIBILITY",
			Self::DISTINCT_LAYOUT => "DISTINCT_LAYOUT",
			Self::RINGBUFFER_TTL_ARM => "RINGBUFFER_TTL_ARM",
			Self::SEAL_LEDGER => "SEAL_LEDGER",
			Self::JOIN_PUBLISHED => "JOIN_PUBLISHED",
			Self::JOIN_PIN => "JOIN_PIN",
			Self::RINGBUFFER_META => "RINGBUFFER_META",
			Self::FORGET_PASS_QUEUE => "FORGET_PASS_QUEUE",
			Self::JOIN_ROW_FORGET => "JOIN_ROW_FORGET",
			Self::JOIN_FORGET_DUE => "JOIN_FORGET_DUE",
			Self::GUEST_ACCUMULATOR => "GUEST_ACCUMULATOR",
			Self::TUMBLING_SEAL => "TUMBLING_SEAL",
			Self::PARTITIONED_RINGBUFFER_ENTRY => "PARTITIONED_RINGBUFFER_ENTRY",
			Self::PARTITIONED_RINGBUFFER_TTL_ARM => "PARTITIONED_RINGBUFFER_TTL_ARM",
			Self::PARTITIONED_RINGBUFFER_META => "PARTITIONED_RINGBUFFER_META",
			Self::CUSTOM_UNMANAGED => "CUSTOM_UNMANAGED",
			Self::CUSTOM_MANAGED => "CUSTOM_MANAGED",
			Self::CUSTOM_MANAGED_DUE => "CUSTOM_MANAGED_DUE",
			Self::CUSTOM_MANAGED_LATEST => "CUSTOM_MANAGED_LATEST",
			Self::LOOKUP_READ => "LOOKUP_READ",
			Self::SESSION_MEMBER => "SESSION_MEMBER",
			Self::ROLLING_PANE => "ROLLING_PANE",
			Self::TAKE_ROW => "TAKE_ROW",
			Self::RINGBUFFER_NEXT_ROW => "RINGBUFFER_NEXT_ROW",
			Self::ROW_TTL_ENTRY => "ROW_TTL_ENTRY",
			Self::PARTITIONED_ROW_TTL_ENTRY => "PARTITIONED_ROW_TTL_ENTRY",
			Self::ROW_TTL_FORWARD => "ROW_TTL_FORWARD",
			Self::PARTITIONED_ROW_TTL_FORWARD => "PARTITIONED_ROW_TTL_FORWARD",
			Self::ROW_TTL_ARM => "ROW_TTL_ARM",
			Self::PARTITIONED_ROW_TTL_ARM => "PARTITIONED_ROW_TTL_ARM",
			_ => return Cow::Owned(format!("{:#04x}", self.0)),
		}
		.into()
	}

	pub fn is_data(&self) -> bool {
		self.0 <= Self::HIGHEST_DATA
	}

	pub fn is_identity(&self) -> bool {
		!self.is_data()
	}

	pub const fn is_known(&self) -> bool {
		REGISTERED[(self.0 >> 6) as usize] & (1u64 << (self.0 & 63)) != 0
	}
}

pub fn is_framed_inner(inner: &[u8]) -> bool {
	inner.is_empty() || OperatorStateKey::decode_inner(inner).is_some_and(|(_, keyspace, _)| keyspace.is_known())
}

const WINDOWED_KEYSPACES: [KeyspaceId; 14] = [
	KeyspaceId::GUEST_ACCUMULATOR,
	KeyspaceId::EMIT,
	KeyspaceId::WINDOW_META,
	KeyspaceId::SEAL_LEDGER,
	KeyspaceId::ROLLING_AGE_OUT,
	KeyspaceId::TUMBLING_SEAL,
	KeyspaceId::FORGET_PASS_QUEUE,
	KeyspaceId::GUEST_ROW_MAPPING,
	KeyspaceId::ROLLING_META,
	KeyspaceId::ROLLING_PANE,
	KeyspaceId::ENGINE_META,
	KeyspaceId::SESSION,
	KeyspaceId::SESSION_MEMBER,
	KeyspaceId::ROW_INDEX,
];

const LOWEST_META: u8 = KeyspaceId::GUEST_ROW_MAPPING.0;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KeyspaceMask(u64);

impl KeyspaceMask {
	pub const fn all() -> Self {
		Self(u64::MAX)
	}

	pub const fn from_bits(bits: u64) -> Self {
		Self(bits)
	}

	pub fn windowed() -> Self {
		Self::of(WINDOWED_KEYSPACES)
	}

	pub fn data() -> Self {
		Self::of((0..=KeyspaceId::HIGHEST_DATA).map(KeyspaceId))
	}

	pub fn of(keyspaces: impl IntoIterator<Item = KeyspaceId>) -> Self {
		let mut mask = Self::default();
		for keyspace in keyspaces {
			mask.insert(keyspace);
		}
		mask
	}

	pub fn holds(self, keyspace: KeyspaceId) -> bool {
		keyspace_bit(keyspace).is_some_and(|bit| self.0 & bit != 0)
	}

	pub fn held(self) -> Vec<KeyspaceId> {
		let mut ids: Vec<KeyspaceId> =
			KEYSPACES.iter().map(|spec| spec.id).filter(|id| self.holds(*id)).collect();
		ids.sort_unstable();
		ids
	}

	pub fn insert(&mut self, keyspace: KeyspaceId) {
		if let Some(bit) = keyspace_bit(keyspace) {
			self.0 |= bit;
		}
	}

	pub fn intersect(self, other: Self) -> Self {
		Self(self.0 & other.0)
	}

	pub fn bits(self) -> u64 {
		self.0
	}
}

fn keyspace_bit(keyspace: KeyspaceId) -> Option<u64> {
	let index = match keyspace.0 {
		id if id <= KeyspaceId::HIGHEST_DATA => id as u32,
		id if id >= LOWEST_META => (KeyspaceId::HIGHEST_DATA as u32) + 1 + (id - LOWEST_META) as u32,
		_ => return None,
	};
	(index < u64::BITS).then(|| 1u64 << index)
}

pub fn guest_may_address(class: OperatorClass, keyspace: KeyspaceId) -> bool {
	match class {
		OperatorClass::Managed => keyspace == KeyspaceId::CUSTOM_MANAGED,
		OperatorClass::Unmanaged => keyspace == KeyspaceId::CUSTOM_UNMANAGED,
		OperatorClass::Nostate => false,
		OperatorClass::Windowed => WINDOWED_KEYSPACES.contains(&keyspace),
	}
}

pub fn is_class_framed_inner(class: OperatorClass, inner: &[u8]) -> bool {
	OperatorStateKey::decode_inner(inner).is_some_and(|(_, keyspace, suffix)| {
		guest_may_address(class, keyspace) && suffix_width_of(keyspace) == Some(suffix.len())
	})
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Eq, Hash)]
#[key(tag = OperatorState)]
pub struct OperatorStateKey {
	pub operator: OperatorId,
	pub group: GroupId,
	pub keyspace: KeyspaceId,
	pub suffix: Vec<u8>,
}

impl OperatorStateKey {
	pub fn new(operator: OperatorId, group: GroupId, keyspace: KeyspaceId, suffix: impl Into<Vec<u8>>) -> Self {
		Self {
			operator,
			group,
			keyspace,
			suffix: suffix.into(),
		}
	}

	pub fn root(operator: OperatorId, keyspace: KeyspaceId, suffix: impl Into<Vec<u8>>) -> Self {
		Self::new(operator, GroupId::ROOT, keyspace, suffix)
	}

	pub fn encoded(
		operator: OperatorId,
		group: GroupId,
		keyspace: KeyspaceId,
		suffix: impl AsRef<[u8]>,
	) -> EncodedKey {
		let suffix = suffix.as_ref();
		let mut serializer = KeySerializer::with_capacity(NODE_GROUP_PREFIX_LEN + 1 + suffix.len());
		serializer
			.extend_u8(KeyTag::OperatorState as u8)
			.extend_u64(operator.0)
			.extend_fixed(*group.as_bytes())
			.extend_u8(keyspace.0)
			.extend_raw(suffix);
		serializer.to_encoded_key()
	}

	pub fn inner(&self) -> EncodedKey {
		let mut serializer = KeySerializer::with_capacity(KEYSPACE_INNER_PREFIX_LEN + self.suffix.len());
		serializer.extend_fixed(*self.group.as_bytes()).extend_u8(self.keyspace.0).extend_raw(&self.suffix);
		serializer.to_encoded_key()
	}

	pub const KEYSPACE_INNER_OFFSET: u32 = GroupId::WIDTH as u32;

	pub fn inner_encoded(group: GroupId, keyspace: KeyspaceId, suffix: impl AsRef<[u8]>) -> GroupStateKey {
		let suffix = suffix.as_ref();
		let mut serializer = KeySerializer::with_capacity(KEYSPACE_INNER_PREFIX_LEN + suffix.len());
		serializer.extend_fixed(*group.as_bytes()).extend_u8(keyspace.0).extend_raw(suffix);
		GroupStateKey(serializer.to_encoded_key())
	}

	pub fn decode_inner(inner: &[u8]) -> Option<(GroupId, KeyspaceId, &[u8])> {
		let mut de = KeyDeserializer::from_bytes(inner);
		let group = de.read_fixed().ok()?;
		let keyspace = de.read_u8().ok()?;
		let suffix = de.read_raw(de.remaining()).ok()?;
		Some((GroupId::from_bytes(group), KeyspaceId(keyspace), suffix))
	}

	pub fn node_range(operator: OperatorId) -> TaggedKeyBoundRange {
		node_range(operator)
	}

	pub fn decode_operator(key: &EncodedKey) -> Option<(OperatorId, EncodedKey)> {
		let mut de = KeyDeserializer::from_bytes(key.as_slice());
		let kind: KeyTag = de.read_u8().ok()?.try_into().ok()?;
		if kind != KeyTag::OperatorState {
			return None;
		}
		let operator = de.read_u64().ok()?;
		let inner = de.read_raw(de.remaining()).ok()?;
		Some((OperatorId(operator), EncodedKey::new(inner)))
	}
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupStateKey(EncodedKey);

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
			Self::Keyspace {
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
			Self::Group(group) => group_range(operator, group),
			Self::GroupData(group) => group_data_range(operator, group),
			Self::GroupIdentity(group) => group_identity_range(operator, group),
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ManagedKey(GroupStateKey);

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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UnmanagedKey(GroupStateKey);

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

fn group_inner_prefix(group: GroupId) -> Vec<u8> {
	let mut serializer = KeySerializer::with_capacity(GroupId::WIDTH);
	serializer.extend_fixed(*group.as_bytes());
	serializer.finish().as_ref().to_vec()
}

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

pub const NODE_PREFIX_LEN: usize = 9;

pub const KEYSPACE_INNER_PREFIX_LEN: usize = GroupId::WIDTH + size_of::<u8>();

pub const NODE_GROUP_PREFIX_LEN: usize = NODE_PREFIX_LEN + GroupId::WIDTH;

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

#[cfg(test)]
mod tests;

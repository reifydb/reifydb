// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Cow;

use reifydb_codec::key::{deserializer::KeyDeserializer, encoded::EncodedKey, serializer::KeySerializer};
use reifydb_macro::KeyCodec;

use super::super::KeyTag;
use crate::{
	interface::catalog::flow::OperatorId,
	key::{
		any::field::{ByteEncoding, Field, KeyFields, RawEncoding, Width},
		bound::TaggedKeyBoundRange,
		operator::{
			keyspace::REGISTERED,
			state::{
				group::GroupId,
				range::{KEYSPACE_INNER_PREFIX_LEN, NODE_GROUP_PREFIX_LEN, node_range},
			},
		},
	},
};
pub mod group;
pub mod group_key;
pub mod mask;
pub mod range;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyspaceId(pub u8);

impl KeyspaceId {
	pub const HIGHEST_DATA: u8 = 0x20;

	pub const LOWEST_OPERATOR_QUEUE: u8 = 0xE0;

	pub const HIGHEST_OPERATOR_QUEUE: u8 = 0xE9;

	pub const NODE_COUNTER: Self = Self(0x25);

	pub const SOURCE_WATERMARK: Self = Self(0x24);

	pub const OPERATOR_QUEUE_TIMER_WHEEL: Self = Self(0xE8);

	pub const JOIN_ROW_MAPPING: Self = Self(0x23);

	pub const GROUP_ROW_MAPPING: Self = Self(0x22);

	pub const GUEST_ROW_MAPPING: Self = Self(0x21);

	pub const ACCUMULATOR: Self = Self(0x00);

	pub const EMIT: Self = Self(0x17);

	pub const OPERATOR_QUEUE_ROLLING_AGE_OUT: Self = Self(0xE0);

	pub const ROW_INDEX: Self = Self(0x18);

	pub const SESSION: Self = Self(0x19);

	pub const ROLLING_META: Self = Self(0x1A);

	pub const ENGINE_META: Self = Self(0x1B);

	pub const DISTINCT_ENTRY: Self = Self(0x01);

	pub const EXTREMUM: Self = Self(0x02);

	pub const JOIN_LEFT: Self = Self(0x03);

	pub const JOIN_RIGHT: Self = Self(0x04);

	pub const JOIN_SCHEMA: Self = Self(0x05);

	pub const RINGBUFFER_FORWARD: Self = Self(0x06);

	pub const RINGBUFFER_ENTRY: Self = Self(0x07);

	pub const GATE_VISIBILITY: Self = Self(0x08);

	pub const DISTINCT_LAYOUT: Self = Self(0x09);

	pub const WINDOW_CELL: Self = Self(0x0A);

	pub const SEAL_LEDGER: Self = Self(0x1C);

	pub const JOIN_PUBLISHED: Self = Self(0x0B);

	pub const JOIN_PIN: Self = Self(0x0C);

	pub const RINGBUFFER_META: Self = Self(0x0D);

	pub const OPERATOR_QUEUE_FORGET_PASS: Self = Self(0xE1);

	pub const JOIN_ROW_FORGET: Self = Self(0x0E);

	pub const GUEST_ACCUMULATOR: Self = Self(0x1D);

	pub const OPERATOR_QUEUE_TUMBLING_SEAL: Self = Self(0xE2);

	pub const PARTITIONED_RINGBUFFER_ENTRY: Self = Self(0x0F);

	pub const GUEST_WINDOW_CELL: Self = Self(0x1E);

	pub const PARTITIONED_RINGBUFFER_META: Self = Self(0x10);

	pub const CUSTOM_UNMANAGED: Self = Self(0x11);

	pub const OPERATOR_QUEUE_JOIN_FORGET_DUE: Self = Self(0xE3);

	pub const CUSTOM_MANAGED: Self = Self(0x12);

	pub const OPERATOR_QUEUE_CUSTOM_MANAGED_DUE: Self = Self(0xE4);

	pub const CUSTOM_MANAGED_LATEST: Self = Self(0x13);

	pub const LOOKUP_READ: Self = Self(0x14);

	pub const SESSION_MEMBER: Self = Self(0x1F);

	pub const ROLLING_PANE: Self = Self(0x20);

	pub const TAKE_ROW: Self = Self(0x15);

	pub const RINGBUFFER_NEXT_ROW: Self = Self(0x16);

	pub const OPERATOR_QUEUE_ROW_TTL_ENTRY: Self = Self(0xE5);

	pub const OPERATOR_QUEUE_PARTITIONED_ROW_TTL_ENTRY: Self = Self(0xE6);

	pub const OPERATOR_QUEUE_FORGET_BATCH: Self = Self(0xE7);

	pub const OPERATOR_QUEUE_CELL_CLOSE: Self = Self(0xE9);

	pub fn name(&self) -> Cow<'static, str> {
		match *self {
			Self::NODE_COUNTER => "NODE_COUNTER",
			Self::SOURCE_WATERMARK => "SOURCE_WATERMARK",
			Self::OPERATOR_QUEUE_TIMER_WHEEL => "OPERATOR_QUEUE_TIMER_WHEEL",
			Self::JOIN_ROW_MAPPING => "JOIN_ROW_MAPPING",
			Self::GROUP_ROW_MAPPING => "GROUP_ROW_MAPPING",
			Self::GUEST_ROW_MAPPING => "GUEST_ROW_MAPPING",
			Self::ACCUMULATOR => "ACCUMULATOR",
			Self::EMIT => "EMIT",
			Self::OPERATOR_QUEUE_ROLLING_AGE_OUT => "OPERATOR_QUEUE_ROLLING_AGE_OUT",
			Self::ROW_INDEX => "ROW_INDEX",
			Self::SESSION => "SESSION",
			Self::ROLLING_META => "ROLLING_META",
			Self::ENGINE_META => "ENGINE_META",
			Self::DISTINCT_ENTRY => "DISTINCT_ENTRY",
			Self::EXTREMUM => "EXTREMUM",
			Self::JOIN_LEFT => "JOIN_LEFT",
			Self::JOIN_RIGHT => "JOIN_RIGHT",
			Self::JOIN_SCHEMA => "JOIN_SCHEMA",
			Self::RINGBUFFER_FORWARD => "RINGBUFFER_FORWARD",
			Self::RINGBUFFER_ENTRY => "RINGBUFFER_ENTRY",
			Self::GATE_VISIBILITY => "GATE_VISIBILITY",
			Self::DISTINCT_LAYOUT => "DISTINCT_LAYOUT",
			Self::WINDOW_CELL => "WINDOW_CELL",
			Self::SEAL_LEDGER => "SEAL_LEDGER",
			Self::JOIN_PUBLISHED => "JOIN_PUBLISHED",
			Self::JOIN_PIN => "JOIN_PIN",
			Self::RINGBUFFER_META => "RINGBUFFER_META",
			Self::OPERATOR_QUEUE_FORGET_PASS => "OPERATOR_QUEUE_FORGET_PASS",
			Self::OPERATOR_QUEUE_FORGET_BATCH => "OPERATOR_QUEUE_FORGET_BATCH",
			Self::OPERATOR_QUEUE_CELL_CLOSE => "OPERATOR_QUEUE_CELL_CLOSE",
			Self::JOIN_ROW_FORGET => "JOIN_ROW_FORGET",
			Self::OPERATOR_QUEUE_JOIN_FORGET_DUE => "OPERATOR_QUEUE_JOIN_FORGET_DUE",
			Self::GUEST_ACCUMULATOR => "GUEST_ACCUMULATOR",
			Self::OPERATOR_QUEUE_TUMBLING_SEAL => "OPERATOR_QUEUE_TUMBLING_SEAL",
			Self::PARTITIONED_RINGBUFFER_ENTRY => "PARTITIONED_RINGBUFFER_ENTRY",
			Self::GUEST_WINDOW_CELL => "GUEST_WINDOW_CELL",
			Self::PARTITIONED_RINGBUFFER_META => "PARTITIONED_RINGBUFFER_META",
			Self::CUSTOM_UNMANAGED => "CUSTOM_UNMANAGED",
			Self::CUSTOM_MANAGED => "CUSTOM_MANAGED",
			Self::OPERATOR_QUEUE_CUSTOM_MANAGED_DUE => "OPERATOR_QUEUE_CUSTOM_MANAGED_DUE",
			Self::CUSTOM_MANAGED_LATEST => "CUSTOM_MANAGED_LATEST",
			Self::LOOKUP_READ => "LOOKUP_READ",
			Self::SESSION_MEMBER => "SESSION_MEMBER",
			Self::ROLLING_PANE => "ROLLING_PANE",
			Self::TAKE_ROW => "TAKE_ROW",
			Self::RINGBUFFER_NEXT_ROW => "RINGBUFFER_NEXT_ROW",
			Self::OPERATOR_QUEUE_ROW_TTL_ENTRY => "OPERATOR_QUEUE_ROW_TTL_ENTRY",
			Self::OPERATOR_QUEUE_PARTITIONED_ROW_TTL_ENTRY => "OPERATOR_QUEUE_PARTITIONED_ROW_TTL_ENTRY",
			_ => return Cow::Owned(format!("{:#04x}", self.0)),
		}
		.into()
	}

	pub fn is_data(&self) -> bool {
		self.0 <= Self::HIGHEST_DATA
	}

	pub fn is_operator_queue(&self) -> bool {
		(Self::LOWEST_OPERATOR_QUEUE..=Self::HIGHEST_OPERATOR_QUEUE).contains(&self.0)
	}

	pub fn is_identity(&self) -> bool {
		!self.is_data()
	}

	pub const fn is_known(&self) -> bool {
		REGISTERED[(self.0 >> 6) as usize] & (1u64 << (self.0 & 63)) != 0
			|| (self.0 >= Self::LOWEST_OPERATOR_QUEUE && self.0 <= Self::HIGHEST_OPERATOR_QUEUE)
	}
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

pub fn is_source_watermark(key: &EncodedKey) -> bool {
	OperatorStateKey::decode_operator(key)
		.and_then(|(_, inner)| {
			OperatorStateKey::decode_inner(inner.as_slice()).map(|(_, keyspace, _)| keyspace)
		})
		.is_some_and(|keyspace| keyspace == KeyspaceId::SOURCE_WATERMARK)
}

fn group_inner_prefix(group: GroupId) -> Vec<u8> {
	let mut serializer = KeySerializer::with_capacity(GroupId::WIDTH);
	serializer.extend_fixed(*group.as_bytes());
	serializer.finish().as_ref().to_vec()
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupStateKey(EncodedKey);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ManagedKey(GroupStateKey);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UnmanagedKey(GroupStateKey);

#[cfg(test)]
mod tests;

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	common::OperatorClass,
	key::operator::{
		keyspace::{KEYSPACES, suffix_width_of},
		state::{KeyspaceId, OperatorStateKey},
	},
};

const WINDOWED_KEYSPACES: [KeyspaceId; 16] = [
	KeyspaceId::GUEST_ACCUMULATOR,
	KeyspaceId::GUEST_WINDOW_CELL,
	KeyspaceId::EMIT,
	KeyspaceId::SEAL_LEDGER,
	KeyspaceId::OPERATOR_QUEUE_ROLLING_AGE_OUT,
	KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL,
	KeyspaceId::OPERATOR_QUEUE_FORGET_PASS,
	KeyspaceId::FORGET_CURSOR,
	KeyspaceId::OPERATOR_QUEUE_FORGET_BATCH,
	KeyspaceId::GUEST_ROW_MAPPING,
	KeyspaceId::ROLLING_META,
	KeyspaceId::ROLLING_PANE,
	KeyspaceId::ENGINE_META,
	KeyspaceId::SESSION,
	KeyspaceId::SESSION_MEMBER,
	KeyspaceId::ROW_INDEX,
];
const LOWEST_META: u8 = KeyspaceId::GUEST_ROW_MAPPING.0;

pub fn is_framed_inner(inner: &[u8]) -> bool {
	inner.is_empty() || OperatorStateKey::decode_inner(inner).is_some_and(|(_, keyspace, _)| keyspace.is_known())
}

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

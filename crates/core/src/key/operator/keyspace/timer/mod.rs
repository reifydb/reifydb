// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{util::hash::xxh3_128, value::datetime::DateTime};

use crate::{
	key::{
		operator::{
			state::{KeyspaceId, group::GroupId},
			traits::Keyspace,
		},
		typed::{
			BoundedKey, DenseKey, KeyLayout,
			direction::{Asc, Direction, KeyField},
			layout::{KeyColumn, KeyColumnType, KeyLayout, KeyValue, KeyValues},
		},
	},
	metrics::heap::HeapSize,
	state::timer::TimerKind,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct TimerWheelKey {
	pub due: Asc<DateTime>,
	pub kind: Asc<TimerKind>,
	pub id: Asc<[u8; 16]>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct TimerIndexKey {
	pub kind: Asc<TimerKind>,
	pub id: Asc<[u8; 16]>,
}

pub fn timer_id(bytes: &[u8]) -> [u8; 16] {
	xxh3_128(bytes).0.to_be_bytes()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimerWheel;

impl Keyspace for TimerWheel {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL;
	const NAME: &'static str = "OPERATOR_QUEUE_TIMER_WHEEL";
	const RANGE_CACHED: bool = true;

	type GroupedKey = TimerWheelKey;
	type Suffix = TimerWheelKey;

	fn split(key: &Self::GroupedKey) -> (GroupId, Self::Suffix) {
		(GroupId::ROOT, *key)
	}

	fn join(_group: GroupId, suffix: Self::Suffix) -> Self::GroupedKey {
		suffix
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimerIndex;

impl Keyspace for TimerIndex {
	const ID: KeyspaceId = KeyspaceId::TIMER_INDEX;
	const NAME: &'static str = "TIMER_INDEX";
	const RANGE_CACHED: bool = true;

	type GroupedKey = TimerIndexKey;
	type Suffix = TimerIndexKey;

	fn split(key: &Self::GroupedKey) -> (GroupId, Self::Suffix) {
		(GroupId::ROOT, *key)
	}

	fn join(_group: GroupId, suffix: Self::Suffix) -> Self::GroupedKey {
		suffix
	}
}

#[cfg(test)]
mod tests;

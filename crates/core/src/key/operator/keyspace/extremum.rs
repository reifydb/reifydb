// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	key::{
		operator::{
			state::{KeyspaceId, group::GroupId},
			traits::Keyspace,
		},
		typed::{
			BoundedKey, DenseKey, KeyLayout,
			direction::{Asc, Desc, Direction, KeyBytes, KeyField},
			layout::{KeyColumn, KeyColumnType, KeyLayout, KeyValue, KeyValues},
		},
	},
	metrics::heap::HeapSize,
};

#[derive(Clone, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct ExtremumKey {
	pub group: Desc<GroupId>,
	pub slot: Asc<u8>,
	pub value: Asc<KeyBytes>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct ExtremumSuffix {
	pub slot: Asc<u8>,
	pub value: Asc<KeyBytes>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Extremum;

impl Keyspace for Extremum {
	const ID: KeyspaceId = KeyspaceId::EXTREMUM;
	const NAME: &'static str = "EXTREMUM";
	const RANGE_CACHED: bool = true;

	type GroupedKey = ExtremumKey;
	type Suffix = ExtremumSuffix;

	fn split(key: &Self::GroupedKey) -> (GroupId, Self::Suffix) {
		(
			key.group.0,
			ExtremumSuffix {
				slot: key.slot,
				value: key.value.clone(),
			},
		)
	}

	fn join(group: GroupId, suffix: Self::Suffix) -> Self::GroupedKey {
		ExtremumKey {
			group: Desc(group),
			slot: suffix.slot,
			value: suffix.value,
		}
	}
}

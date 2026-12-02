// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::row_number::RowNumber;

use crate::{
	key::{
		operator::{
			state::{KeyspaceId, group::GroupId},
			traits::Keyspace,
		},
		typed::{
			BoundedKey, DenseKey, KeyLayout,
			direction::{Asc, Desc, Direction, KeyField},
			layout::{KeyColumn, KeyColumnType, KeyLayout, KeyValue, KeyValues},
		},
	},
	metrics::heap::HeapSize,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct DistinctEntryKey {
	pub group: Desc<GroupId>,
	pub row: Asc<RowNumber>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct DistinctLayoutKey {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DistinctEntry;

impl Keyspace for DistinctEntry {
	const ID: KeyspaceId = KeyspaceId::DISTINCT_ENTRY;
	const NAME: &'static str = "DISTINCT_ENTRY";
	const RANGE_CACHED: bool = true;

	type GroupedKey = DistinctEntryKey;
	type Suffix = Asc<RowNumber>;

	fn split(key: &Self::GroupedKey) -> (GroupId, Self::Suffix) {
		(key.group.0, key.row)
	}

	fn join(group: GroupId, suffix: Self::Suffix) -> Self::GroupedKey {
		DistinctEntryKey {
			group: Desc(group),
			row: suffix,
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DistinctLayout;

impl Keyspace for DistinctLayout {
	const ID: KeyspaceId = KeyspaceId::DISTINCT_LAYOUT;
	const NAME: &'static str = "DISTINCT_LAYOUT";
	const RANGE_CACHED: bool = true;

	type GroupedKey = DistinctLayoutKey;
	type Suffix = DistinctLayoutKey;

	fn split(key: &Self::GroupedKey) -> (GroupId, Self::Suffix) {
		(GroupId::ROOT, *key)
	}

	fn join(_group: GroupId, suffix: Self::Suffix) -> Self::GroupedKey {
		suffix
	}
}

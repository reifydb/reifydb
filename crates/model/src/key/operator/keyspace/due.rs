// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::util::hash::Hash128;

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
pub struct RollingAgeOutKey {
	pub threshold: Asc<u64>,
	pub owner: Desc<Hash128>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct TumblingSealSuffix {
	pub threshold: Asc<u64>,
	pub owner: Desc<Hash128>,
	pub window_start: Desc<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct ForgetPassQueueKey {
	pub group: Desc<GroupId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct ForgetBatchKey {
	pub group: Desc<GroupId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct CellCloseKey {
	pub group: Desc<GroupId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct CustomManagedDueKey {
	pub threshold: Asc<u64>,
	pub group: Desc<GroupId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct CustomManagedLatestKey {
	pub group: Desc<GroupId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RollingAgeOut;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TumblingSeal;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForgetPassQueue;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForgetBatch;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CellCloseQueue;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CustomManagedDue;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CustomManagedLatest;

impl Keyspace for CustomManagedLatest {
	const ID: KeyspaceId = KeyspaceId::CUSTOM_MANAGED_LATEST;
	const NAME: &'static str = "CUSTOM_MANAGED_LATEST";

	type GroupedKey = CustomManagedLatestKey;
	type Suffix = CustomManagedLatestKey;

	fn split(key: &Self::GroupedKey) -> (GroupId, Self::Suffix) {
		(GroupId::ROOT, *key)
	}

	fn join(_group: GroupId, suffix: Self::Suffix) -> Self::GroupedKey {
		suffix
	}
}

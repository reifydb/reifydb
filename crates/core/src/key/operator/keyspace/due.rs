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
	pub threshold: Desc<u64>,
	pub owner: Desc<Hash128>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct TumblingSealKey {
	pub group: Desc<GroupId>,
	pub threshold: Desc<u64>,
	pub owner: Desc<Hash128>,
	pub window_start: Desc<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct TumblingSealSuffix {
	pub threshold: Desc<u64>,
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
pub struct ForgetCursorKey {}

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

impl Keyspace for RollingAgeOut {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_ROLLING_AGE_OUT;
	const NAME: &'static str = "OPERATOR_QUEUE_ROLLING_AGE_OUT";
	const RANGE_CACHED: bool = true;

	type GroupedKey = RollingAgeOutKey;
	type Suffix = RollingAgeOutKey;

	fn split(key: &Self::GroupedKey) -> (GroupId, Self::Suffix) {
		(GroupId::ROOT, *key)
	}

	fn join(_group: GroupId, suffix: Self::Suffix) -> Self::GroupedKey {
		suffix
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TumblingSeal;

impl Keyspace for TumblingSeal {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL;
	const NAME: &'static str = "OPERATOR_QUEUE_TUMBLING_SEAL";
	const RANGE_CACHED: bool = true;

	type GroupedKey = TumblingSealKey;
	type Suffix = TumblingSealSuffix;

	fn split(key: &Self::GroupedKey) -> (GroupId, Self::Suffix) {
		(
			key.group.0,
			TumblingSealSuffix {
				threshold: key.threshold,
				owner: key.owner,
				window_start: key.window_start,
			},
		)
	}

	fn join(group: GroupId, suffix: Self::Suffix) -> Self::GroupedKey {
		TumblingSealKey {
			group: Desc(group),
			threshold: suffix.threshold,
			owner: suffix.owner,
			window_start: suffix.window_start,
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForgetPassQueue;

impl Keyspace for ForgetPassQueue {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_FORGET_PASS;
	const NAME: &'static str = "OPERATOR_QUEUE_FORGET_PASS";
	const RANGE_CACHED: bool = true;

	type GroupedKey = ForgetPassQueueKey;
	type Suffix = ForgetPassQueueKey;

	fn split(key: &Self::GroupedKey) -> (GroupId, Self::Suffix) {
		(GroupId::ROOT, *key)
	}

	fn join(_group: GroupId, suffix: Self::Suffix) -> Self::GroupedKey {
		suffix
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForgetBatch;

impl Keyspace for ForgetBatch {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_FORGET_BATCH;
	const NAME: &'static str = "OPERATOR_QUEUE_FORGET_BATCH";
	const RANGE_CACHED: bool = true;

	type GroupedKey = ForgetBatchKey;
	type Suffix = ForgetBatchKey;

	fn split(key: &Self::GroupedKey) -> (GroupId, Self::Suffix) {
		(GroupId::ROOT, *key)
	}

	fn join(_group: GroupId, suffix: Self::Suffix) -> Self::GroupedKey {
		suffix
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForgetCursor;

impl Keyspace for ForgetCursor {
	const ID: KeyspaceId = KeyspaceId::FORGET_CURSOR;
	const NAME: &'static str = "FORGET_CURSOR";
	const RANGE_CACHED: bool = true;

	type GroupedKey = ForgetCursorKey;
	type Suffix = ();

	fn split(_key: &Self::GroupedKey) -> (GroupId, Self::Suffix) {
		(GroupId::ROOT, ())
	}

	fn join(_group: GroupId, _suffix: Self::Suffix) -> Self::GroupedKey {
		ForgetCursorKey {}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CustomManagedDue;

impl Keyspace for CustomManagedDue {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_CUSTOM_MANAGED_DUE;
	const NAME: &'static str = "OPERATOR_QUEUE_CUSTOM_MANAGED_DUE";
	const RANGE_CACHED: bool = true;

	type GroupedKey = CustomManagedDueKey;
	type Suffix = CustomManagedDueKey;

	fn split(key: &Self::GroupedKey) -> (GroupId, Self::Suffix) {
		(GroupId::ROOT, *key)
	}

	fn join(_group: GroupId, suffix: Self::Suffix) -> Self::GroupedKey {
		suffix
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CustomManagedLatest;

impl Keyspace for CustomManagedLatest {
	const ID: KeyspaceId = KeyspaceId::CUSTOM_MANAGED_LATEST;
	const NAME: &'static str = "CUSTOM_MANAGED_LATEST";
	const RANGE_CACHED: bool = true;

	type GroupedKey = CustomManagedLatestKey;
	type Suffix = CustomManagedLatestKey;

	fn split(key: &Self::GroupedKey) -> (GroupId, Self::Suffix) {
		(GroupId::ROOT, *key)
	}

	fn join(_group: GroupId, suffix: Self::Suffix) -> Self::GroupedKey {
		suffix
	}
}

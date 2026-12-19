// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use crate::key::{
	operator::{
		keyspace::{
			due::{
				CustomManagedDue, CustomManagedDueKey, ForgetBatch, ForgetBatchKey, ForgetPassQueue,
				ForgetPassQueueKey, RollingAgeOut, RollingAgeOutKey, TumblingSeal, TumblingSealSuffix,
			},
			join::{JoinForgetDue, JoinForgetDueKey},
			row_ttl::{PartitionedRowTtlEntry, PartitionedRowTtlEntryKey, RowTtlEntry, RowTtlEntryKey},
			timer::{TimerWheel, TimerWheelKey},
		},
		state::KeyspaceId,
	},
	typed::layout::KeyLayout,
};

pub const QUEUE_COUNT: usize = 9;

pub const QUEUES: [QueueSpec; QUEUE_COUNT] = [
	spec::<RollingAgeOut>(),
	spec::<ForgetPassQueue>(),
	spec::<TumblingSeal>(),
	spec::<JoinForgetDue>(),
	spec::<CustomManagedDue>(),
	spec::<RowTtlEntry>(),
	spec::<PartitionedRowTtlEntry>(),
	spec::<ForgetBatch>(),
	spec::<TimerWheel>(),
];

pub trait QueueKey: Copy + Debug + 'static {
	const ID: KeyspaceId;
	const NAME: &'static str;

	type Key: KeyLayout;

	fn lead_len(key: &[u8]) -> usize;
}

#[derive(Clone, Copy, Debug)]
pub struct QueueSpec {
	pub id: KeyspaceId,
	pub name: &'static str,
	pub lead_len: fn(&[u8]) -> usize,
}

const fn spec<Q: QueueKey>() -> QueueSpec {
	QueueSpec {
		id: Q::ID,
		name: Q::NAME,
		lead_len: Q::lead_len,
	}
}

pub fn queue_slot(id: KeyspaceId) -> Option<usize> {
	id.is_queue().then(|| (id.0 - KeyspaceId::LOWEST_QUEUE) as usize)
}

const fn first_column_width<K: KeyLayout>() -> usize {
	K::COLUMNS[0].ty.width()
}

const fn last_column_width<K: KeyLayout>() -> usize {
	K::COLUMNS[K::COLUMNS.len() - 1].ty.width()
}

impl QueueKey for RollingAgeOut {
	const ID: KeyspaceId = KeyspaceId::QUEUE_ROLLING_AGE_OUT;
	const NAME: &'static str = "QUEUE_ROLLING_AGE_OUT";

	type Key = RollingAgeOutKey;

	fn lead_len(_key: &[u8]) -> usize {
		const { first_column_width::<Self::Key>() }
	}
}

impl QueueKey for ForgetPassQueue {
	const ID: KeyspaceId = KeyspaceId::QUEUE_FORGET_PASS;
	const NAME: &'static str = "QUEUE_FORGET_PASS";

	type Key = ForgetPassQueueKey;

	fn lead_len(_key: &[u8]) -> usize {
		0
	}
}

impl QueueKey for TumblingSeal {
	const ID: KeyspaceId = KeyspaceId::QUEUE_TUMBLING_SEAL;
	const NAME: &'static str = "QUEUE_TUMBLING_SEAL";

	type Key = TumblingSealSuffix;

	fn lead_len(_key: &[u8]) -> usize {
		const { first_column_width::<Self::Key>() }
	}
}

impl QueueKey for JoinForgetDue {
	const ID: KeyspaceId = KeyspaceId::QUEUE_JOIN_FORGET_DUE;
	const NAME: &'static str = "QUEUE_JOIN_FORGET_DUE";

	type Key = JoinForgetDueKey;

	fn lead_len(_key: &[u8]) -> usize {
		const { first_column_width::<Self::Key>() }
	}
}

impl QueueKey for CustomManagedDue {
	const ID: KeyspaceId = KeyspaceId::QUEUE_CUSTOM_MANAGED_DUE;
	const NAME: &'static str = "QUEUE_CUSTOM_MANAGED_DUE";

	type Key = CustomManagedDueKey;

	fn lead_len(_key: &[u8]) -> usize {
		const { first_column_width::<Self::Key>() }
	}
}

impl QueueKey for RowTtlEntry {
	const ID: KeyspaceId = KeyspaceId::QUEUE_ROW_TTL_ENTRY;
	const NAME: &'static str = "QUEUE_ROW_TTL_ENTRY";

	type Key = RowTtlEntryKey;

	fn lead_len(_key: &[u8]) -> usize {
		const { first_column_width::<Self::Key>() }
	}
}

impl QueueKey for PartitionedRowTtlEntry {
	const ID: KeyspaceId = KeyspaceId::QUEUE_PARTITIONED_ROW_TTL_ENTRY;
	const NAME: &'static str = "QUEUE_PARTITIONED_ROW_TTL_ENTRY";

	type Key = PartitionedRowTtlEntryKey;

	fn lead_len(key: &[u8]) -> usize {
		key.len().checked_sub(const { last_column_width::<Self::Key>() }).unwrap_or_else(|| {
			panic!("{} key of {} bytes is shorter than its row tail", Self::NAME, key.len())
		})
	}
}

impl QueueKey for ForgetBatch {
	const ID: KeyspaceId = KeyspaceId::QUEUE_FORGET_BATCH;
	const NAME: &'static str = "QUEUE_FORGET_BATCH";

	type Key = ForgetBatchKey;

	fn lead_len(_key: &[u8]) -> usize {
		0
	}
}

impl QueueKey for TimerWheel {
	const ID: KeyspaceId = KeyspaceId::QUEUE_TIMER_WHEEL;
	const NAME: &'static str = "QUEUE_TIMER_WHEEL";

	type Key = TimerWheelKey;

	fn lead_len(_key: &[u8]) -> usize {
		const { first_column_width::<Self::Key>() }
	}
}

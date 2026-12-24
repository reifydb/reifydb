// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use reifydb_value::value::{datetime::DateTime, partition::Partition};

use crate::key::{
	operator::{
		keyspace::{
			columns_fixed_width,
			due::{
				CellCloseKey, CellCloseQueue, CustomManagedDue, CustomManagedDueKey, ForgetBatch,
				ForgetBatchKey, ForgetPassQueue, ForgetPassQueueKey, RollingAgeOut, RollingAgeOutKey,
				TumblingSeal, TumblingSealSuffix,
			},
			join::{JoinForgetDue, JoinForgetDueKey},
			row_ttl::{PartitionedRowTtlEntry, PartitionedRowTtlEntryKey, RowTtlEntry, RowTtlEntryKey},
			timer::{TimerWheel, TimerWheelKey},
		},
		state::KeyspaceId,
	},
	typed::{BoundedKey, direction::Asc, layout::KeyLayout},
};

pub const OPERATOR_QUEUE_COUNT: usize = 10;

pub const OPERATOR_QUEUES: [OperatorQueueSpec; OPERATOR_QUEUE_COUNT] = [
	spec::<RollingAgeOut>(),
	spec::<ForgetPassQueue>(),
	spec::<TumblingSeal>(),
	spec::<JoinForgetDue>(),
	spec::<CustomManagedDue>(),
	spec::<RowTtlEntry>(),
	spec::<PartitionedRowTtlEntry>(),
	spec::<ForgetBatch>(),
	spec::<TimerWheel>(),
	spec::<CellCloseQueue>(),
];

pub trait OperatorQueueKey: Copy + Debug + 'static {
	const ID: KeyspaceId;
	const NAME: &'static str;

	type Key: KeyLayout;

	fn lead_len(key: &[u8]) -> usize;
}

pub trait DueOperatorQueueKey: OperatorQueueKey {
	type Due;

	fn at(due: &Self::Due) -> Self::Key;
}

#[derive(Clone, Copy, Debug)]
pub struct OperatorQueueSpec {
	pub id: KeyspaceId,
	pub name: &'static str,
	pub lead_len: fn(&[u8]) -> usize,
	pub width: Option<usize>,
}

const fn spec<Q: OperatorQueueKey>() -> OperatorQueueSpec {
	OperatorQueueSpec {
		id: Q::ID,
		name: Q::NAME,
		lead_len: Q::lead_len,
		width: columns_fixed_width(<Q::Key as KeyLayout>::COLUMNS),
	}
}

pub fn operator_queue_slot(id: KeyspaceId) -> Option<usize> {
	id.is_operator_queue().then(|| (id.0 - KeyspaceId::LOWEST_OPERATOR_QUEUE) as usize)
}

const fn first_column_width<K: KeyLayout>() -> usize {
	K::COLUMNS[0].ty.width()
}

const fn last_column_width<K: KeyLayout>() -> usize {
	K::COLUMNS[K::COLUMNS.len() - 1].ty.width()
}

impl OperatorQueueKey for RollingAgeOut {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_ROLLING_AGE_OUT;
	const NAME: &'static str = "OPERATOR_QUEUE_ROLLING_AGE_OUT";

	type Key = RollingAgeOutKey;

	fn lead_len(_key: &[u8]) -> usize {
		const { first_column_width::<Self::Key>() }
	}
}

impl OperatorQueueKey for ForgetPassQueue {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_FORGET_PASS;
	const NAME: &'static str = "OPERATOR_QUEUE_FORGET_PASS";

	type Key = ForgetPassQueueKey;

	fn lead_len(_key: &[u8]) -> usize {
		0
	}
}

impl OperatorQueueKey for TumblingSeal {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL;
	const NAME: &'static str = "OPERATOR_QUEUE_TUMBLING_SEAL";

	type Key = TumblingSealSuffix;

	fn lead_len(_key: &[u8]) -> usize {
		const { first_column_width::<Self::Key>() }
	}
}

impl OperatorQueueKey for JoinForgetDue {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_JOIN_FORGET_DUE;
	const NAME: &'static str = "OPERATOR_QUEUE_JOIN_FORGET_DUE";

	type Key = JoinForgetDueKey;

	fn lead_len(_key: &[u8]) -> usize {
		const { first_column_width::<Self::Key>() }
	}
}

impl OperatorQueueKey for CustomManagedDue {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_CUSTOM_MANAGED_DUE;
	const NAME: &'static str = "OPERATOR_QUEUE_CUSTOM_MANAGED_DUE";

	type Key = CustomManagedDueKey;

	fn lead_len(_key: &[u8]) -> usize {
		const { first_column_width::<Self::Key>() }
	}
}

impl OperatorQueueKey for RowTtlEntry {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY;
	const NAME: &'static str = "OPERATOR_QUEUE_ROW_TTL_ENTRY";

	type Key = RowTtlEntryKey;

	fn lead_len(_key: &[u8]) -> usize {
		const { first_column_width::<Self::Key>() }
	}
}

impl OperatorQueueKey for PartitionedRowTtlEntry {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_PARTITIONED_ROW_TTL_ENTRY;
	const NAME: &'static str = "OPERATOR_QUEUE_PARTITIONED_ROW_TTL_ENTRY";

	type Key = PartitionedRowTtlEntryKey;

	fn lead_len(key: &[u8]) -> usize {
		key.len().checked_sub(const { last_column_width::<Self::Key>() }).unwrap_or_else(|| {
			panic!("{} key of {} bytes is shorter than its row tail", Self::NAME, key.len())
		})
	}
}

impl OperatorQueueKey for ForgetBatch {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_FORGET_BATCH;
	const NAME: &'static str = "OPERATOR_QUEUE_FORGET_BATCH";

	type Key = ForgetBatchKey;

	fn lead_len(_key: &[u8]) -> usize {
		0
	}
}

impl OperatorQueueKey for CellCloseQueue {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE;
	const NAME: &'static str = "OPERATOR_QUEUE_CELL_CLOSE";

	type Key = CellCloseKey;

	fn lead_len(_key: &[u8]) -> usize {
		0
	}
}

impl OperatorQueueKey for TimerWheel {
	const ID: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL;
	const NAME: &'static str = "OPERATOR_QUEUE_TIMER_WHEEL";

	type Key = TimerWheelKey;

	fn lead_len(_key: &[u8]) -> usize {
		const { first_column_width::<Self::Key>() }
	}
}

impl DueOperatorQueueKey for RollingAgeOut {
	type Due = u64;

	fn at(due: &u64) -> RollingAgeOutKey {
		RollingAgeOutKey {
			threshold: Asc(*due),
			owner: BoundedKey::low(),
		}
	}
}

impl DueOperatorQueueKey for TumblingSeal {
	type Due = u64;

	fn at(due: &u64) -> TumblingSealSuffix {
		TumblingSealSuffix {
			threshold: Asc(*due),
			owner: BoundedKey::low(),
			window_start: BoundedKey::low(),
		}
	}
}

impl DueOperatorQueueKey for CustomManagedDue {
	type Due = u64;

	fn at(due: &u64) -> CustomManagedDueKey {
		CustomManagedDueKey {
			threshold: Asc(*due),
			group: BoundedKey::low(),
		}
	}
}

impl DueOperatorQueueKey for RowTtlEntry {
	type Due = DateTime;

	fn at(due: &DateTime) -> RowTtlEntryKey {
		RowTtlEntryKey {
			due: Asc(*due),
			first_row: BoundedKey::low(),
		}
	}
}

impl DueOperatorQueueKey for PartitionedRowTtlEntry {
	type Due = (Partition, DateTime);

	fn at(due: &(Partition, DateTime)) -> PartitionedRowTtlEntryKey {
		PartitionedRowTtlEntryKey {
			partition: Asc(due.0.clone()),
			due: Asc(due.1),
			first_row: BoundedKey::low(),
		}
	}
}

impl DueOperatorQueueKey for JoinForgetDue {
	type Due = DateTime;

	fn at(due: &DateTime) -> JoinForgetDueKey {
		JoinForgetDueKey {
			at: Asc(*due),
			group: BoundedKey::low(),
			side: BoundedKey::low(),
			row: BoundedKey::low(),
		}
	}
}

impl DueOperatorQueueKey for TimerWheel {
	type Due = DateTime;

	fn at(due: &DateTime) -> TimerWheelKey {
		TimerWheelKey {
			due: Asc(*due),
			kind: BoundedKey::low(),
			key: BoundedKey::low(),
		}
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::keyspace::row_ttl::{
			PartitionedRowTtlEntry, PartitionedRowTtlEntryKey, RowTtlEntry, RowTtlEntryKey,
		},
		typed::direction::Asc,
	},
	state::{operator_queue::DueOperatorQueue, timer::TimerKind},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use crate::{
	operator::sink::row_ttl::{DueEntry, RowTtl, decode_state},
	timer::{Timer, extension::TimerExtension, wheel::TimerWheel},
	transaction::{deferred::DeferredTransaction, operator_queue::TxnOperatorQueue},
};

impl RowTtl {
	pub(crate) fn push(
		&self,
		txn: &mut DeferredTransaction,
		entries: Vec<(Option<Partition>, DateTime, RowNumber, EncodedPodRow)>,
	) -> Result<(), ValueError> {
		let mut plain: HashMap<RowTtlEntryKey, EncodedPodRow> = HashMap::new();
		let mut partitioned: HashMap<PartitionedRowTtlEntryKey, EncodedPodRow> = HashMap::new();
		for (partition, due, row, payload) in entries {
			match partition {
				Some(partition) => {
					partitioned.insert(
						PartitionedRowTtlEntryKey {
							partition: Asc(partition),
							due: Asc(due),
							row: Asc(row),
						},
						payload,
					);
				}
				None => {
					plain.insert(
						RowTtlEntryKey {
							due: Asc(due),
							row: Asc(row),
						},
						payload,
					);
				}
			}
		}
		DueOperatorQueue::<RowTtlEntry>::arm(&mut queue(txn, self.operator), plain.into_iter().collect())?;
		DueOperatorQueue::<PartitionedRowTtlEntry>::arm(
			&mut queue(txn, self.operator),
			partitioned.into_iter().collect(),
		)
	}

	pub(crate) fn pop(
		&self,
		txn: &mut DeferredTransaction,
		partition: &Option<Partition>,
		through: DateTime,
		limit: usize,
	) -> Result<Vec<DueEntry>, ValueError> {
		let popped: Vec<(RowNumber, EncodedPodRow)> = match partition {
			Some(partition) => DueOperatorQueue::<PartitionedRowTtlEntry>::pop_range(
				&mut queue(txn, self.operator),
				Bound::Included(&(partition.clone(), DateTime::MIN)),
				&(partition.clone(), through),
				limit,
			)?
			.into_iter()
			.map(|(key, payload)| (key.row.0, payload))
			.collect(),
			None => DueOperatorQueue::<RowTtlEntry>::pop_due(
				&mut queue(txn, self.operator),
				&through,
				limit,
			)?
			.into_iter()
			.map(|(key, payload)| (key.row.0, payload))
			.collect(),
		};
		popped.into_iter()
			.map(|(row, payload)| {
				let bytes: Vec<u8> = decode_state(&payload, "RowTtlEntry")?;
				Ok(DueEntry {
					row,
					key: EncodedKey::new(bytes),
				})
			})
			.collect()
	}

	pub(crate) fn earliest(
		&self,
		txn: &mut DeferredTransaction,
		partition: &Option<Partition>,
	) -> Result<Option<DateTime>, ValueError> {
		Ok(match partition {
			Some(partition) => DueOperatorQueue::<PartitionedRowTtlEntry>::earliest_from(
				&mut queue(txn, self.operator),
				&(partition.clone(), DateTime::MIN),
			)?
			.filter(|key| key.partition.0 == *partition)
			.map(|key| key.due.0),
			None => DueOperatorQueue::<RowTtlEntry>::earliest(&mut queue(txn, self.operator))?
				.map(|key| key.due.0),
		})
	}

	pub(crate) fn armed_due(
		&self,
		txn: &mut DeferredTransaction,
		partition: &Option<Partition>,
	) -> Result<Option<DateTime>, ValueError> {
		TimerWheel::armed(self.operator, txn, TimerKind::RowTtl, &self.timer_key(partition))
	}

	pub(crate) fn arm(
		&self,
		txn: &mut DeferredTransaction,
		partition: &Option<Partition>,
		earliest: Option<DateTime>,
	) -> Result<(), ValueError> {
		if self.armed_due(txn, partition)? == earliest {
			return Ok(());
		}
		let key = self.timer_key(partition);
		match earliest {
			Some(due) => txn.arm_timer(
				self.operator,
				&Timer {
					due,
					kind: TimerKind::RowTtl,
					key,
				},
			),
			None => txn.disarm_timer_by_key(self.operator, TimerKind::RowTtl, &key),
		}
	}
}

fn queue(txn: &mut DeferredTransaction, operator: OperatorId) -> TxnOperatorQueue<'_, DeferredTransaction> {
	TxnOperatorQueue {
		txn,
		operator,
	}
}

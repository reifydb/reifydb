// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashSet},
	ops::Bound,
};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::keyspace::{
			operator_queue::OperatorQueueKey,
			row_ttl::{PartitionedRowTtlEntry, PartitionedRowTtlEntryKey, RowTtlEntry, RowTtlEntryKey},
		},
		typed::direction::Asc,
	},
	state::{operator_queue::DueOperatorQueue, timer::TimerKind, typed::SuffixBytes},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use crate::{
	operator::sink::row_ttl::{CUT_PAGE, DueEntry, RowTtl, batch::Batch},
	timer::{Timer, extension::TimerExtension, wheel::TimerWheel},
	transaction::{
		deferred::DeferredTransaction,
		operator_queue::{OperatorQueueExtension, TxnOperatorQueue},
	},
};

const BUCKET_NANOS: i64 = 1_000_000_000;

impl RowTtl {
	pub(crate) fn push(
		&self,
		txn: &mut DeferredTransaction,
		entries: Vec<(Option<Partition>, DateTime, RowNumber, EncodedKey)>,
	) -> Result<(), ValueError> {
		let mut groups: BTreeMap<(Option<Partition>, DateTime), Vec<(RowNumber, EncodedKey)>> = BTreeMap::new();
		for (partition, due, row, key) in entries {
			groups.entry((partition, bucket(due))).or_default().push((row, key));
		}
		let mut plain: Vec<(RowTtlEntryKey, EncodedPodRow)> = Vec::new();
		let mut partitioned: Vec<(PartitionedRowTtlEntryKey, EncodedPodRow)> = Vec::new();
		for ((partition, due), rows) in groups {
			for (first_row, batch) in self.merged(txn, &partition, due, Batch::new(rows))? {
				match &partition {
					Some(partition) => partitioned.push((
						PartitionedRowTtlEntryKey {
							partition: Asc(partition.clone()),
							due: Asc(due),
							first_row: Asc(first_row),
						},
						batch.encode(),
					)),
					None => plain.push((
						RowTtlEntryKey {
							due: Asc(due),
							first_row: Asc(first_row),
						},
						batch.encode(),
					)),
				}
			}
		}
		DueOperatorQueue::<RowTtlEntry>::arm(&mut queue(txn, self.operator), plain)?;
		DueOperatorQueue::<PartitionedRowTtlEntry>::arm(&mut queue(txn, self.operator), partitioned)
	}

	fn merged(
		&self,
		txn: &mut DeferredTransaction,
		partition: &Option<Partition>,
		due: DateTime,
		batch: Batch,
	) -> Result<BTreeMap<RowNumber, Batch>, ValueError> {
		let mut work = batch.split(CUT_PAGE);
		let mut done: BTreeMap<RowNumber, Batch> = BTreeMap::new();
		let mut peeked: HashSet<RowNumber> = HashSet::new();
		while let Some(batch) = work.pop() {
			let first_row = batch.first_row();
			let stored = match done.remove(&first_row) {
				Some(held) => Some(held),
				None if peeked.insert(first_row) => {
					self.stored_batch(txn, partition, due, first_row)?
				}
				None => None,
			};
			match stored {
				Some(mut stored) => {
					stored.merge(batch);
					work.extend(stored.split(CUT_PAGE));
				}
				None => {
					done.insert(first_row, batch);
				}
			}
		}
		Ok(done)
	}

	fn stored_batch(
		&self,
		txn: &mut DeferredTransaction,
		partition: &Option<Partition>,
		due: DateTime,
		first_row: RowNumber,
	) -> Result<Option<Batch>, ValueError> {
		let (id, key) = match partition {
			Some(partition) => (
				PartitionedRowTtlEntry::ID,
				PartitionedRowTtlEntryKey {
					partition: Asc(partition.clone()),
					due: Asc(due),
					first_row: Asc(first_row),
				}
				.to_suffix_bytes(),
			),
			None => (
				RowTtlEntry::ID,
				RowTtlEntryKey {
					due: Asc(due),
					first_row: Asc(first_row),
				}
				.to_suffix_bytes(),
			),
		};
		txn.operator_queue_get(self.operator, id, &key).map(|payload| Batch::decode(&payload)).transpose()
	}

	pub(crate) fn pop(
		&self,
		txn: &mut DeferredTransaction,
		partition: &Option<Partition>,
		through: DateTime,
		rows: usize,
	) -> Result<Vec<DueEntry>, ValueError> {
		let mut out = Vec::new();
		while out.len() < rows {
			let popped: Option<EncodedPodRow> = match partition {
				Some(partition) => DueOperatorQueue::<PartitionedRowTtlEntry>::pop_range(
					&mut queue(txn, self.operator),
					Bound::Included(&(partition.clone(), DateTime::MIN)),
					&(partition.clone(), through),
					1,
				)?
				.into_iter()
				.next()
				.map(|(_, payload)| payload),
				None => DueOperatorQueue::<RowTtlEntry>::pop_due(
					&mut queue(txn, self.operator),
					&through,
					1,
				)?
				.into_iter()
				.next()
				.map(|(_, payload)| payload),
			};
			let Some(payload) = popped else {
				break;
			};
			out.extend(Batch::decode(&payload)?.into_rows().into_iter().map(|(row, key)| DueEntry {
				row,
				key,
			}));
		}
		Ok(out)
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

pub(crate) fn bucket(due: DateTime) -> DateTime {
	let nanos = due.to_nanos();
	match nanos.rem_euclid(BUCKET_NANOS) {
		0 => due,
		rest => DateTime::from_nanos(nanos.saturating_sub(rest).saturating_add(BUCKET_NANOS)),
	}
}

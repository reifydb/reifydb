// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashSet},
	ops::Bound,
};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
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
	timer::{extension::TimerExtension, wheel::TimerWheel},
	transaction::{
		deferred::DeferredTransaction,
		operator_queue::{OperatorQueueExtension, TxnOperatorQueue},
	},
};

const BUCKET_NANOS: i64 = 1_000_000_000;

pub(crate) struct Popped {
	pub(crate) due: Vec<DueEntry>,
	pub(crate) next: Option<DateTime>,
}

impl RowTtl {
	pub(crate) fn push(
		&self,
		txn: &mut DeferredTransaction,
		mut entries: Vec<(Option<Partition>, DateTime, RowNumber, EncodedKey)>,
	) -> Result<(), ValueError> {
		entries.sort_by(|(left, left_due, ..), (right, right_due, ..)| {
			left.cmp(right).then_with(|| bucket(*left_due).cmp(&bucket(*right_due)))
		});
		let mut entries = entries.into_iter().peekable();
		let mut plain: Vec<(RowTtlEntryKey, EncodedPodRow)> = Vec::new();
		let mut partitioned: Vec<(PartitionedRowTtlEntryKey, EncodedPodRow)> = Vec::new();
		while let Some((partition, at, row, key)) = entries.next() {
			let due = bucket(at);
			let mut rows = vec![(row, at, key)];
			while let Some((_, at, row, key)) =
				entries.next_if(|(next, at, ..)| *next == partition && bucket(*at) == due)
			{
				rows.push((row, at, key));
			}
			for (first_row, batch) in self.merged(txn, &partition, due, Batch::new(rows))? {
				match &partition {
					Some(partition) => partitioned.push((
						PartitionedRowTtlEntryKey {
							partition: Asc(partition.clone()),
							due: Asc(due),
							first_row: Asc(first_row),
						},
						batch.encode(due),
					)),
					None => plain.push((
						RowTtlEntryKey {
							due: Asc(due),
							first_row: Asc(first_row),
						},
						batch.encode(due),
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
		txn.operator_queue_get(self.operator, id, &key).map(|payload| Batch::decode(&payload, due)).transpose()
	}

	pub(crate) fn pop(
		&self,
		txn: &mut DeferredTransaction,
		partition: &Option<Partition>,
		line: DateTime,
		rows: usize,
	) -> Result<Popped, ValueError> {
		let mut due = Vec::new();
		let mut kept: Vec<Batch> = Vec::new();
		let mut full = false;
		loop {
			if due.len() >= rows {
				full = true;
				break;
			}
			let popped: Option<(DateTime, EncodedPodRow)> = match partition {
				Some(partition) => DueOperatorQueue::<PartitionedRowTtlEntry>::pop_range(
					&mut queue(txn, self.operator),
					Bound::Included(&(partition.clone(), DateTime::MIN)),
					&(partition.clone(), line),
					1,
				)?
				.into_iter()
				.next()
				.map(|(key, payload)| (key.due.0, payload)),
				None => DueOperatorQueue::<RowTtlEntry>::pop_due(
					&mut queue(txn, self.operator),
					&line,
					1,
				)?
				.into_iter()
				.next()
				.map(|(key, payload)| (key.due.0, payload)),
			};
			let Some((bucket, payload)) = popped else {
				break;
			};
			let (cut, rest) = Batch::decode(&payload, bucket)?.cut(line);
			due.extend(cut.into_iter().map(|(row, key)| DueEntry {
				row,
				key,
			}));
			kept.extend(rest);
		}
		let queued = self.earliest_after(
			txn,
			partition,
			if full {
				DateTime::MIN
			} else {
				line
			},
		)?;
		let next = kept.iter().map(Batch::earliest_due).chain(queued).min();
		let back = kept
			.into_iter()
			.flat_map(Batch::into_rows)
			.map(|(row, at, key)| (partition.clone(), at, row, key))
			.collect();
		self.push(txn, back)?;
		Ok(Popped {
			due,
			next,
		})
	}

	pub(crate) fn earliest_after(
		&self,
		txn: &mut DeferredTransaction,
		partition: &Option<Partition>,
		after: DateTime,
	) -> Result<Option<DateTime>, ValueError> {
		let from = DateTime::from_nanos(after.to_nanos().saturating_add(1));
		Ok(match partition {
			Some(partition) => DueOperatorQueue::<PartitionedRowTtlEntry>::earliest_from(
				&mut queue(txn, self.operator),
				&(partition.clone(), from),
			)?
			.filter(|key| key.partition.0 == *partition)
			.map(|key| key.due.0),
			None => DueOperatorQueue::<RowTtlEntry>::earliest_from(&mut queue(txn, self.operator), &from)?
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
	DateTime::from_nanos(nanos.saturating_sub(nanos.rem_euclid(BUCKET_NANOS)))
}

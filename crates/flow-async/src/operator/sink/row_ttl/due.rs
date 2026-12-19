// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, slice};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	key::{
		operator::{
			keyspace::row_ttl::{PartitionedRowTtlEntryKey, RowTtlEntryKey},
			state::{KeyspaceId, group::GroupId, group_key::GroupStateRange},
		},
		typed::{BoundedKey, direction::Asc, layout::KeyLayout},
	},
	state::{timer::TimerKind, typed::SuffixBytes},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use crate::{
	error::FlowAsyncError,
	operator::sink::row_ttl::{DueEntry, RowTtl, decode_state, encode_state},
	timer::{Timer, extension::TimerExtension},
	transaction::{
		deferred::DeferredTransaction,
		state::{StateExtension, StateRange},
	},
};

impl RowTtl {
	pub(crate) fn armed_due(
		&mut self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
	) -> Result<Option<DateTime>, ValueError> {
		if let Some(armed) = self.armed.get(&partition) {
			return Ok(*armed);
		}
		let arm_key = self.arm_key(&partition);
		let armed = match txn.state_get(self.operator, slice::from_ref(&arm_key))?.pop().flatten() {
			Some(row) => Some(DateTime::from_nanos(decode_state::<i64>(&row, "RowTtlArm")?)),
			None => None,
		};
		self.armed.insert(partition, armed);
		Ok(armed)
	}

	pub(crate) fn earliest_from(
		&self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
		from: DateTime,
	) -> Result<Option<DateTime>, ValueError> {
		Ok(self.due_entries(txn, partition, Some(from), None, 1)?.first().map(|entry| entry.due))
	}

	pub(crate) fn earliest_after(
		&self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
		due: DateTime,
		row: RowNumber,
	) -> Result<Option<DateTime>, ValueError> {
		let (keyspace, cursor) = match &partition {
			Some(partition) => (
				KeyspaceId::OPERATOR_QUEUE_PARTITIONED_ROW_TTL_ENTRY,
				PartitionedRowTtlEntryKey {
					partition: Asc(partition.clone()),
					due: Asc(due),
					row: Asc(row),
				}
				.to_suffix_bytes(),
			),
			None => (
				KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
				RowTtlEntryKey {
					due: Asc(due),
					row: Asc(row),
				}
				.to_suffix_bytes(),
			),
		};
		Ok(self.scan(txn, partition, keyspace, Bound::Excluded(cursor), None, 1)?
			.first()
			.map(|entry| entry.due))
	}

	pub(crate) fn arm(
		&mut self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
		armed: Option<DateTime>,
		earliest: Option<DateTime>,
	) -> Result<(), ValueError> {
		if armed == earliest {
			return Ok(());
		}
		let arm_key = self.arm_key(&partition);
		let key = self.timer_key(&partition);
		if let Some(at) = armed {
			txn.disarm_timer(
				self.operator,
				&Timer {
					due: at,
					kind: TimerKind::RowTtl,
					key: key.clone(),
				},
			)?;
		}
		match earliest {
			Some(at) => {
				txn.arm_timer(
					self.operator,
					&Timer {
						due: at,
						kind: TimerKind::RowTtl,
						key,
					},
				)?;
				txn.state_set(
					self.operator,
					vec![(arm_key, encode_state(&at.to_nanos(), "RowTtlArm")?)],
				)?;
			}
			None => txn.state_remove(self.operator, &[arm_key])?,
		}
		self.armed.insert(partition, earliest);
		Ok(())
	}

	pub(crate) fn due_entries(
		&self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
		from: Option<DateTime>,
		until: Option<DateTime>,
		limit: usize,
	) -> Result<Vec<DueEntry>, ValueError> {
		let (keyspace, start) = match (partition.clone(), from) {
			(Some(partition), from) => (
				KeyspaceId::OPERATOR_QUEUE_PARTITIONED_ROW_TTL_ENTRY,
				Bound::Included(
					PartitionedRowTtlEntryKey {
						partition: Asc(partition),
						due: from.map_or_else(BoundedKey::low, Asc),
						row: BoundedKey::low(),
					}
					.to_suffix_bytes(),
				),
			),
			(None, Some(from)) => (
				KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
				Bound::Included(
					RowTtlEntryKey {
						due: Asc(from),
						row: BoundedKey::low(),
					}
					.to_suffix_bytes(),
				),
			),
			(None, None) => (KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, Bound::Unbounded),
		};
		self.scan(txn, partition, keyspace, start, until, limit)
	}

	fn scan(
		&self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
		keyspace: KeyspaceId,
		start: Bound<Vec<u8>>,
		until: Option<DateTime>,
		limit: usize,
	) -> Result<Vec<DueEntry>, ValueError> {
		let end = match (partition.clone(), until) {
			(Some(partition), until) => Bound::Included(
				PartitionedRowTtlEntryKey {
					partition: Asc(partition),
					due: until.map_or_else(KeyLayout::high, Asc),
					row: KeyLayout::high(),
				}
				.to_suffix_bytes(),
			),
			(None, Some(until)) => Bound::Included(
				RowTtlEntryKey {
					due: Asc(until),
					row: KeyLayout::high(),
				}
				.to_suffix_bytes(),
			),
			(None, None) => Bound::Unbounded,
		};
		let range = GroupStateRange::Keyspace {
			group: GroupId::ROOT,
			keyspace,
			start,
			end,
		};
		let items: Vec<_> = match limit {
			1 => txn.state_first(self.operator, range, "row_ttl::due")?.into_iter().collect(),
			_ => {
				txn.state_range(self.operator, StateRange::forward(range, "row_ttl::due").limit(limit))?
					.items
			}
		};
		let mut due = Vec::with_capacity(items.len());
		for item in items {
			let Some((at, owner, row)) = self.decode_entry(&item.key) else {
				return Err(ValueError::from(FlowAsyncError::Decode {
					state: "RowTtlEntry",
					cause: "a row ttl entry key must decode as its keyspace".to_string(),
				}));
			};
			if owner != partition || until.is_some_and(|until| at > until) {
				break;
			}
			let bytes: Vec<u8> = decode_state(&EncodedPodRow::from(item.bytes), "RowTtlEntry")?;
			due.push(DueEntry {
				due: at,
				row,
				key: EncodedKey::new(bytes),
			});
		}
		Ok(due)
	}
}

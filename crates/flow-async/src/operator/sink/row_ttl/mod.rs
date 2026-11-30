// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap, HashSet},
	ops::Bound,
	slice,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		operator::state::{decode_body, encode},
		pod::EncodedPodRow,
	},
};
use reifydb_core::{
	interface::{
		catalog::{flow::OperatorId, ringbuffer::EvictionVisibility},
		change::Diffs,
	},
	key::{
		any::TaggedKey,
		operator::{
			keyspace::row_ttl::{
				PartitionedRowTtlArm, PartitionedRowTtlArmKey, PartitionedRowTtlEntry,
				PartitionedRowTtlEntryKey, PartitionedRowTtlForward, PartitionedRowTtlForwardKey,
				RowTtlArm, RowTtlArmKey, RowTtlEntry, RowTtlEntryKey, RowTtlForward, RowTtlForwardKey,
			},
			state::{GroupId, GroupStateKey, GroupStateRange, KeyspaceId},
		},
		typed::{BoundedKey, direction::Asc, layout::KeyLayout},
	},
	state::{
		timer::TimerKind,
		typed::{SuffixBytes, typed_key},
	},
};
use reifydb_flow::{error::FlowSinkError, operator::sink::RowWrites};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration, partition::Partition, row_number::RowNumber},
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
	error::FlowAsyncError,
	operator::TimedOutput,
	timer::{Timer, extension::TimerExtension},
	transaction::{
		FlowTransaction,
		deferred::DeferredTransaction,
		state::{StateExtension, StateRange},
	},
};

const CUT_PAGE: usize = 1024;

type RowId = (Option<Partition>, RowNumber);

pub struct RowTtl {
	operator: OperatorId,
	ttl: Duration,
	eviction: EvictionVisibility,
	partitioned: bool,
}

struct DueEntry {
	due: DateTime,
	row: RowNumber,
	key: EncodedKey,
}

impl RowTtl {
	pub fn new(operator: OperatorId, ttl: Duration, eviction: EvictionVisibility, partitioned: bool) -> Self {
		Self {
			operator,
			ttl,
			eviction,
			partitioned,
		}
	}

	pub fn track(&self, txn: &mut DeferredTransaction, writes: RowWrites) -> Result<(), ValueError> {
		if writes.is_empty() {
			return Ok(());
		}
		let mut ids: Vec<RowId> = writes.cleared.clone();
		ids.extend(writes.written.iter().map(|write| (write.partition, write.row)));
		let mut current = self.stored_dues(txn, &ids)?;
		let mut ops: HashMap<GroupStateKey, Option<EncodedPodRow>> = HashMap::new();
		let mut added: BTreeMap<Option<Partition>, DateTime> = BTreeMap::new();

		for id in writes.cleared {
			if current.insert(id, None).flatten().is_some() {
				ops.insert(self.forward_key(id.0, id.1), None);
			}
		}
		for (index, write) in writes.written.into_iter().enumerate() {
			let id = (write.partition, write.row);
			let Some(time) = write.time else {
				return Err(ValueError::from(FlowSinkError::MissingSystemColumn {
					column: "time",
					row_idx: index,
				}));
			};
			let due = time.saturating_add(self.ttl);
			let old = current.insert(id, Some(due)).flatten();
			if old.is_none_or(|old| due < old) {
				added.entry(id.0).and_modify(|at| *at = (*at).min(due)).or_insert(due);
				ops.insert(
					self.entry_key(id.0, due, id.1),
					Some(encode_state(&write.key.to_vec(), "RowTtlEntry")?),
				);
			}
			ops.insert(self.forward_key(id.0, id.1), Some(encode_state(&due.to_nanos(), "RowTtlForward")?));
		}

		let mut sets = Vec::new();
		let mut removes = Vec::new();
		for (key, op) in ops {
			match op {
				Some(row) => sets.push((key, row)),
				None => removes.push(key),
			}
		}
		if !removes.is_empty() {
			txn.state_remove(self.operator, &removes)?;
		}
		if !sets.is_empty() {
			txn.state_set(self.operator, sets)?;
		}

		for (partition, due) in added {
			let armed = self.armed_due(txn, partition)?;
			if armed.is_none_or(|at| due < at) {
				self.arm(txn, partition, armed, Some(due))?;
			}
		}
		Ok(())
	}

	pub fn on_timer(
		&self,
		txn: &mut DeferredTransaction,
		timer: &Timer,
	) -> Result<Option<TimedOutput>, ValueError> {
		if timer.kind != TimerKind::RowTtl {
			return Ok(None);
		}
		let partition = self.timer_partition(&timer.key)?;
		let armed = self.armed_due(txn, partition)?;
		let from = armed.map_or(timer.due, |at| at.min(timer.due));
		let due = self.due_entries(txn, partition, Some(from), Some(timer.due), CUT_PAGE)?;
		let last = due.last().map(|entry| (entry.due, entry.row));
		let ids: Vec<RowId> = due.iter().map(|entry| (partition, entry.row)).collect();
		let current = self.stored_dues(txn, &ids)?;
		let mut handled = HashSet::with_capacity(due.len());
		let mut removes = Vec::with_capacity(due.len() * 2);
		let mut sets = Vec::new();
		let mut keys = Vec::new();
		for entry in due {
			removes.push(self.entry_key(partition, entry.due, entry.row));
			if !handled.insert(entry.row) {
				continue;
			}
			match current.get(&(partition, entry.row)).copied().flatten() {
				None => {}
				Some(at) if at <= timer.due => {
					removes.push(self.forward_key(partition, entry.row));
					keys.push(entry.key);
				}
				Some(at) => sets.push((
					self.entry_key(partition, at, entry.row),
					encode_state(&entry.key.to_vec(), "RowTtlEntry")?,
				)),
			}
		}
		if !removes.is_empty() {
			txn.state_remove(self.operator, &removes)?;
		}
		if !sets.is_empty() {
			txn.state_set(self.operator, sets)?;
		}
		let cut = !keys.is_empty();
		match self.eviction {
			EvictionVisibility::Visible if cut => txn.pending_mut().remove(keys),
			EvictionVisibility::Visible => {}
			EvictionVisibility::Silent => {
				for key in keys {
					txn.pending_mut().remove_silent(key);
				}
			}
		}
		let earliest = match last {
			Some((due, row)) => self.earliest_after(txn, partition, due, row)?,
			None => self.earliest_from(txn, partition, from)?,
		};
		if armed == earliest && earliest == Some(timer.due) {
			txn.arm_timer(self.operator, timer)?;
		} else {
			self.arm(txn, partition, armed, earliest)?;
		}
		Ok(cut.then(|| TimedOutput::new(Diffs::new(), timer.due)))
	}

	fn stored_dues(
		&self,
		txn: &mut DeferredTransaction,
		ids: &[RowId],
	) -> Result<HashMap<RowId, Option<DateTime>>, ValueError> {
		let keys: Vec<GroupStateKey> = ids.iter().map(|id| self.forward_key(id.0, id.1)).collect();
		let mut dues = HashMap::with_capacity(ids.len());
		for (id, row) in ids.iter().zip(txn.state_get(self.operator, &keys)?) {
			let due = match row {
				Some(row) => Some(DateTime::from_nanos(decode_state::<i64>(&row, "RowTtlForward")?)),
				None => None,
			};
			dues.entry(*id).or_insert(due);
		}
		Ok(dues)
	}

	fn armed_due(
		&self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
	) -> Result<Option<DateTime>, ValueError> {
		let arm_key = self.arm_key(partition);
		match txn.state_get(self.operator, slice::from_ref(&arm_key))?.pop().flatten() {
			Some(row) => Ok(Some(DateTime::from_nanos(decode_state::<i64>(&row, "RowTtlArm")?))),
			None => Ok(None),
		}
	}

	fn earliest_from(
		&self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
		from: DateTime,
	) -> Result<Option<DateTime>, ValueError> {
		Ok(self.due_entries(txn, partition, Some(from), None, 1)?.first().map(|entry| entry.due))
	}

	fn earliest_after(
		&self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
		due: DateTime,
		row: RowNumber,
	) -> Result<Option<DateTime>, ValueError> {
		let (keyspace, cursor) = match partition {
			Some(partition) => (
				KeyspaceId::PARTITIONED_ROW_TTL_ENTRY,
				PartitionedRowTtlEntryKey {
					partition: Asc(partition),
					due: Asc(due),
					row: Asc(row),
				}
				.to_suffix_bytes(),
			),
			None => (
				KeyspaceId::ROW_TTL_ENTRY,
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

	fn arm(
		&self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
		armed: Option<DateTime>,
		earliest: Option<DateTime>,
	) -> Result<(), ValueError> {
		if armed == earliest {
			return Ok(());
		}
		let arm_key = self.arm_key(partition);
		let key = self.timer_key(partition);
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
		Ok(())
	}

	fn due_entries(
		&self,
		txn: &mut DeferredTransaction,
		partition: Option<Partition>,
		from: Option<DateTime>,
		until: Option<DateTime>,
		limit: usize,
	) -> Result<Vec<DueEntry>, ValueError> {
		let (keyspace, start) = match (partition, from) {
			(Some(partition), from) => (
				KeyspaceId::PARTITIONED_ROW_TTL_ENTRY,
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
				KeyspaceId::ROW_TTL_ENTRY,
				Bound::Included(
					RowTtlEntryKey {
						due: Asc(from),
						row: BoundedKey::low(),
					}
					.to_suffix_bytes(),
				),
			),
			(None, None) => (KeyspaceId::ROW_TTL_ENTRY, Bound::Unbounded),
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
		let end = match (partition, until) {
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

	fn decode_entry(&self, key: &TaggedKey) -> Option<(DateTime, Option<Partition>, RowNumber)> {
		let TaggedKey::OperatorState(decoded) = key else {
			return None;
		};
		if self.partitioned {
			let entry = PartitionedRowTtlEntryKey::from_suffix_bytes(&decoded.suffix)?;
			Some((entry.due.0, Some(entry.partition.0), entry.row.0))
		} else {
			let entry = RowTtlEntryKey::from_suffix_bytes(&decoded.suffix)?;
			Some((entry.due.0, None, entry.row.0))
		}
	}

	fn entry_key(&self, partition: Option<Partition>, due: DateTime, row: RowNumber) -> GroupStateKey {
		match partition {
			Some(partition) => typed_key::<PartitionedRowTtlEntry>(
				GroupId::ROOT,
				&PartitionedRowTtlEntryKey {
					partition: Asc(partition),
					due: Asc(due),
					row: Asc(row),
				},
			),
			None => typed_key::<RowTtlEntry>(
				GroupId::ROOT,
				&RowTtlEntryKey {
					due: Asc(due),
					row: Asc(row),
				},
			),
		}
	}

	fn forward_key(&self, partition: Option<Partition>, row: RowNumber) -> GroupStateKey {
		match partition {
			Some(partition) => typed_key::<PartitionedRowTtlForward>(
				GroupId::ROOT,
				&PartitionedRowTtlForwardKey {
					partition: Asc(partition),
					row: Asc(row),
				},
			),
			None => typed_key::<RowTtlForward>(
				GroupId::ROOT,
				&RowTtlForwardKey {
					row: Asc(row),
				},
			),
		}
	}

	fn arm_key(&self, partition: Option<Partition>) -> GroupStateKey {
		match partition {
			Some(partition) => typed_key::<PartitionedRowTtlArm>(
				GroupId::ROOT,
				&PartitionedRowTtlArmKey {
					partition: Asc(partition),
				},
			),
			None => typed_key::<RowTtlArm>(GroupId::ROOT, &RowTtlArmKey {}),
		}
	}

	fn timer_key(&self, partition: Option<Partition>) -> EncodedKey {
		match partition {
			Some(partition) => EncodedKey::new(
				PartitionedRowTtlArmKey {
					partition: Asc(partition),
				}
				.to_suffix_bytes(),
			),
			None => EncodedKey::new(Vec::new()),
		}
	}

	fn timer_partition(&self, key: &EncodedKey) -> Result<Option<Partition>, ValueError> {
		if !self.partitioned {
			return Ok(None);
		}
		PartitionedRowTtlArmKey::from_suffix_bytes(key.as_slice()).map(|key| Some(key.partition.0)).ok_or_else(
			|| {
				ValueError::from(FlowAsyncError::Decode {
					state: "RowTtlArm",
					cause: "a row ttl timer key must decode as a partition".to_string(),
				})
			},
		)
	}
}

fn encode_state<T: Serialize>(value: &T, state: &'static str) -> Result<EncodedPodRow, ValueError> {
	encode(value).map_err(|e| {
		ValueError::from(FlowAsyncError::Encode {
			state,
			cause: e.to_string(),
		})
	})
}

fn decode_state<T: DeserializeOwned>(row: &EncodedPodRow, state: &'static str) -> Result<T, ValueError> {
	decode_body(row).map_err(|e| {
		ValueError::from(FlowAsyncError::Decode {
			state,
			cause: e.to_string(),
		})
	})
}

#[cfg(test)]
mod tests;

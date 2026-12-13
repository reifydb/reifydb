// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, HashMap, HashSet};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		operator::state::{decode_body, encode},
		pod::EncodedPodRow,
	},
};
use reifydb_core::{
	interface::{
		catalog::{flow::OperatorId, id::object::ViewId, ringbuffer::EvictionVisibility},
		change::Diffs,
	},
	key::operator::state::GroupStateKey,
	state::timer::TimerKind,
};
use reifydb_flow::{
	error::FlowSinkError,
	operator::sink::{RowChange, RowWrites},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration, partition::Partition, row_number::RowNumber},
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
	error::FlowAsyncError,
	operator::{TimedOutput, sink::announce::announce_removed},
	timer::{Timer, extension::TimerExtension},
	transaction::{FlowTransaction, deferred::DeferredTransaction, state::StateExtension},
};

mod due;
mod keys;

const CUT_PAGE: usize = 1024;

type RowId = (Option<Partition>, RowNumber);

pub struct RowTtl {
	operator: OperatorId,
	view: ViewId,
	ttl: Duration,
	eviction: EvictionVisibility,
	partitioned: bool,
}

pub struct TimerOutcome {
	pub output: Option<TimedOutput>,
	pub emptied: Option<Partition>,
}

pub struct DueCut {
	pub partition: Option<Partition>,
	pub rows: Vec<RowNumber>,
	pub keys: Vec<EncodedKey>,
	pub emptied: bool,
}

pub(crate) struct DueEntry {
	due: DateTime,
	row: RowNumber,
	key: EncodedKey,
}

impl RowTtl {
	pub fn new(
		operator: OperatorId,
		view: ViewId,
		ttl: Duration,
		eviction: EvictionVisibility,
		partitioned: bool,
	) -> Self {
		Self {
			operator,
			view,
			ttl,
			eviction,
			partitioned,
		}
	}

	pub fn track(&self, txn: &mut DeferredTransaction, writes: RowWrites) -> Result<(), ValueError> {
		if writes.is_empty() {
			return Ok(());
		}
		let ids: Vec<RowId> = writes
			.changes
			.iter()
			.map(|change| match change {
				RowChange::Cleared(partition, row) => (*partition, *row),
				RowChange::Written(write) => (write.partition, write.row),
			})
			.collect();
		let mut current = self.stored_dues(txn, &ids)?;
		let mut ops: HashMap<GroupStateKey, Option<EncodedPodRow>> = HashMap::new();
		let mut added: BTreeMap<Option<Partition>, DateTime> = BTreeMap::new();

		let mut index = 0;
		for change in writes.changes {
			let write = match change {
				RowChange::Cleared(partition, row) => {
					if current.insert((partition, row), None).flatten().is_some() {
						ops.insert(self.forward_key(partition, row), None);
					}
					continue;
				}
				RowChange::Written(write) => write,
			};
			let id = (write.partition, write.row);
			let Some(time) = write.time else {
				return Err(ValueError::from(FlowSinkError::MissingSystemColumn {
					column: "time",
					row_idx: index,
				}));
			};
			index += 1;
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

	pub fn eviction(&self) -> EvictionVisibility {
		self.eviction
	}

	pub fn on_timer(&self, txn: &mut DeferredTransaction, timer: &Timer) -> Result<TimerOutcome, ValueError> {
		let Some(cut) = self.due_cut(txn, timer)? else {
			return Ok(TimerOutcome {
				output: None,
				emptied: None,
			});
		};
		let any = !cut.keys.is_empty();
		match self.eviction {
			EvictionVisibility::Visible if any => {
				announce_removed(txn, self.view, &cut.keys, &cut.rows)?;
				txn.pending_mut().remove(cut.keys);
			}
			EvictionVisibility::Visible => {}
			EvictionVisibility::Silent => {
				for key in cut.keys {
					txn.pending_mut().remove_silent(key);
				}
			}
		}
		Ok(TimerOutcome {
			output: any.then(|| TimedOutput::new(Diffs::new(), timer.due)),
			emptied: cut.partition.filter(|_| cut.emptied),
		})
	}

	pub fn due_cut(&self, txn: &mut DeferredTransaction, timer: &Timer) -> Result<Option<DueCut>, ValueError> {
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
		let mut cut_rows = Vec::new();
		for entry in due {
			removes.push(self.entry_key(partition, entry.due, entry.row));
			if !handled.insert(entry.row) {
				continue;
			}
			match current.get(&(partition, entry.row)).copied().flatten() {
				None => {}
				Some(at) if at <= timer.due => {
					removes.push(self.forward_key(partition, entry.row));
					cut_rows.push(entry.row);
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
		let earliest = match last {
			Some((due, row)) => self.earliest_after(txn, partition, due, row)?,
			None => self.earliest_from(txn, partition, from)?,
		};
		if armed == earliest && earliest == Some(timer.due) {
			txn.arm_timer(self.operator, timer)?;
		} else {
			self.arm(txn, partition, armed, earliest)?;
		}
		Ok(Some(DueCut {
			partition,
			rows: cut_rows,
			keys,
			emptied: earliest.is_none(),
		}))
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

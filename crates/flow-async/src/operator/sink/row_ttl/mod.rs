// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, HashSet};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::{EncodedBytes, SHAPE_HEADER_SIZE, read_storage_time},
		operator::state::{decode_body, encode},
		pod::EncodedPodRow,
	},
};
use reifydb_core::{
	interface::{
		catalog::{flow::OperatorId, id::object::ViewId, ringbuffer::EvictionVisibility},
		change::Diffs,
	},
	state::timer::TimerKind,
};
use reifydb_flow::{error::FlowSinkError, operator::sink::RowWrites, txn::FlowGet};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration, partition::Partition, row_number::RowNumber},
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
	error::FlowAsyncError,
	operator::{OperatorOutput, sink::announce::announce_removed},
	timer::Timer,
	transaction::{FlowTransaction, deferred::DeferredTransaction},
};

mod due;
mod keys;

const CUT_PAGE: usize = 1024;

pub struct RowTtl {
	operator: OperatorId,
	view: ViewId,
	ttl: Duration,
	eviction: EvictionVisibility,
	partitioned: bool,
}

pub struct TimerOutcome {
	pub output: Option<OperatorOutput>,
	pub rows: Vec<RowNumber>,
	pub emptied: Option<Partition>,
}

pub struct DueCut {
	pub partition: Option<Partition>,
	pub rows: Vec<RowNumber>,
	pub keys: Vec<EncodedKey>,
	pub emptied: bool,
}

pub(crate) struct DueEntry {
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

	pub fn track(&mut self, txn: &mut DeferredTransaction, writes: RowWrites) -> Result<(), ValueError> {
		if writes.is_empty() {
			return Ok(());
		}
		let mut entries = Vec::new();
		let mut added: BTreeMap<Option<Partition>, DateTime> = BTreeMap::new();
		for (row_idx, write) in writes.changes.into_iter().enumerate() {
			let Some(time) = write.time else {
				return Err(ValueError::from(FlowSinkError::MissingSystemColumn {
					column: "time",
					row_idx,
				}));
			};
			if write.previous.is_some_and(|previous| previous <= time) {
				continue;
			}
			let due = time.saturating_add(self.ttl);
			added.entry(write.partition.clone()).and_modify(|at| *at = (*at).min(due)).or_insert(due);
			entries.push((
				write.partition,
				due,
				write.row,
				encode_state(&write.key.to_vec(), "RowTtlEntry")?,
			));
		}
		self.push(txn, entries)?;

		for (partition, due) in added {
			let armed = self.armed_due(txn, &partition)?;
			if armed.is_none_or(|at| due < at) {
				self.arm(txn, &partition, Some(due))?;
			}
		}
		Ok(())
	}

	pub fn eviction(&self) -> EvictionVisibility {
		self.eviction
	}

	pub fn on_timer(&mut self, txn: &mut DeferredTransaction, timer: &Timer) -> Result<TimerOutcome, ValueError> {
		let Some(cut) = self.due_cut(txn, timer)? else {
			return Ok(TimerOutcome {
				output: None,
				rows: Vec::new(),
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
			output: any.then(|| OperatorOutput::all(Diffs::new(), timer.due)),
			rows: cut.rows,
			emptied: cut.partition.filter(|_| cut.emptied),
		})
	}

	pub fn due_cut(&mut self, txn: &mut DeferredTransaction, timer: &Timer) -> Result<Option<DueCut>, ValueError> {
		if timer.kind != TimerKind::RowTtl {
			return Ok(None);
		}
		let partition = self.timer_partition(&timer.key)?;
		let due = self.pop(txn, &partition, timer.due, CUT_PAGE)?;
		let view_keys: Vec<EncodedKey> = due.iter().map(|entry| entry.key.clone()).collect();
		let stored = txn.get(&view_keys)?;
		let mut handled = HashSet::with_capacity(due.len());
		let mut moved = Vec::new();
		let mut keys = Vec::new();
		let mut cut_rows = Vec::new();
		for (entry, stored) in due.into_iter().zip(stored) {
			let Some(stored) = stored else {
				continue;
			};
			if !handled.insert(entry.row) {
				continue;
			}
			let at = stored_time(&stored)?.saturating_add(self.ttl);
			if at <= timer.due {
				cut_rows.push(entry.row);
				keys.push(entry.key);
			} else {
				moved.push((
					partition.clone(),
					at,
					entry.row,
					encode_state(&entry.key.to_vec(), "RowTtlEntry")?,
				));
			}
		}
		self.push(txn, moved)?;
		let earliest = self.earliest(txn, &partition)?;
		self.arm(txn, &partition, earliest)?;
		Ok(Some(DueCut {
			partition,
			rows: cut_rows,
			keys,
			emptied: earliest.is_none(),
		}))
	}
}

fn stored_time(row: &EncodedBytes) -> Result<DateTime, ValueError> {
	(row.len() >= SHAPE_HEADER_SIZE).then(|| read_storage_time(row)).flatten().ok_or_else(|| {
		ValueError::from(FlowAsyncError::Decode {
			state: "RowTtlViewRow",
			cause: "a stored view row with a row ttl must carry its time".to_string(),
		})
	})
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

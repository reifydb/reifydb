// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, BTreeSet, HashSet};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::bytes::{EncodedBytes, SHAPE_HEADER_SIZE, read_storage_time},
};
use reifydb_flow::{error::FlowSinkError, operator::sink::RowWrites, txn::FlowGet};
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	interface::{
		catalog::{flow::OperatorId, id::object::ViewId, ringbuffer::EvictionVisibility},
		change::Diffs,
	},
	key::operator::state::KeyspaceId,
	state::{row_ttl::address::BlockRow, timer::TimerKind},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration, partition::Partition, row_number::RowNumber},
};

use crate::{
	error::FlowAsyncError,
	operator::{
		OperatorOutput,
		sink::{
			announce::announce_removed,
			row_ttl::{
				blocks::{pop_due, put_rows},
				source::KeySource,
			},
		},
	},
	transaction::{FlowTransaction, deferred::DeferredTransaction, operator_queue::OperatorQueueExtension},
};

mod blocks;
mod due;
pub(crate) mod peek;
pub mod source;

const CUT_PAGE: usize = 1024;

pub struct RowTtl {
	operator: OperatorId,
	view: ViewId,
	ttl: Duration,
	eviction: EvictionVisibility,
	keys: KeySource,
}

pub struct TimerOutcome {
	pub output: Option<OperatorOutput>,
	pub emptied: Vec<Partition>,
}

pub struct CutGroup {
	pub partition: Option<Partition>,
	pub rows: Vec<RowNumber>,
	pub keys: Vec<EncodedKey>,
}

pub struct DueCut {
	pub groups: Vec<CutGroup>,
	pub emptied: Vec<Partition>,
}

impl RowTtl {
	pub fn new(
		operator: OperatorId,
		view: ViewId,
		ttl: Duration,
		eviction: EvictionVisibility,
		keys: KeySource,
	) -> Self {
		Self {
			operator,
			view,
			ttl,
			eviction,
			keys,
		}
	}

	pub fn track(
		&mut self,
		txn: &mut DeferredTransaction,
		writes: RowWrites,
	) -> Result<Vec<Partition>, ValueError> {
		let mut rows = Vec::new();
		let mut earliest: Option<DateTime> = None;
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
			earliest = Some(earliest.map_or(due, |at| at.min(due)));
			rows.push(BlockRow {
				row: write.row,
				due,
				address: self.keys.address_of(&write.key)?,
				partition: write.partition,
			});
		}
		let Some(due) = earliest else {
			return Ok(Vec::new());
		};
		let left = put_rows(txn, self.operator, rows)?;
		if self.armed_due(txn)?.is_none_or(|at| due < at) {
			self.arm(txn, Some(due))?;
		}
		Ok(self.emptied(txn, left))
	}

	pub fn eviction(&self) -> EvictionVisibility {
		self.eviction
	}

	pub fn keys(&self) -> KeySource {
		self.keys
	}

	pub fn on_timer(&mut self, txn: &mut DeferredTransaction, timer: &Timer) -> Result<TimerOutcome, ValueError> {
		let Some(cut) = self.due_cut(txn, timer)? else {
			return Ok(TimerOutcome {
				output: None,
				emptied: Vec::new(),
			});
		};
		let mut rows = Vec::new();
		let mut keys = Vec::new();
		for group in cut.groups {
			rows.extend(group.rows);
			keys.extend(group.keys);
		}
		let any = !keys.is_empty();
		match self.eviction {
			EvictionVisibility::Visible if any => {
				announce_removed(txn, self.view, &keys, &rows)?;
				txn.pending_mut().remove(keys);
			}
			EvictionVisibility::Visible => {}
			EvictionVisibility::Silent => {
				for key in keys {
					txn.pending_mut().remove_silent(key);
				}
			}
		}
		Ok(TimerOutcome {
			output: any.then(|| OperatorOutput::all(Diffs::new(), timer.due)),
			emptied: cut.emptied,
		})
	}

	pub fn due_cut(&mut self, txn: &mut DeferredTransaction, timer: &Timer) -> Result<Option<DueCut>, ValueError> {
		if timer.kind != TimerKind::RowTtl {
			return Ok(None);
		}
		let line = txn.flow_watermark().map_or(timer.due, |at| at.max(timer.due));
		let popped = pop_due(txn, self.operator, line, CUT_PAGE)?;
		let view_keys: Vec<EncodedKey> = popped.rows.iter().map(|row| self.keys.key(row)).collect();
		let stored = txn.get(&view_keys)?;
		let mut left: BTreeSet<Partition> =
			popped.rows.iter().filter_map(|row| row.partition.clone()).collect();
		let mut handled = HashSet::with_capacity(popped.rows.len());
		let mut moved = Vec::new();
		let mut groups: BTreeMap<Option<Partition>, CutGroup> = BTreeMap::new();
		let mut next = popped.next;
		for ((row, key), stored) in popped.rows.into_iter().zip(view_keys).zip(stored) {
			let Some(stored) = stored else {
				continue;
			};
			if !handled.insert(row.row) {
				continue;
			}
			let at = stored_time(&stored)?.saturating_add(self.ttl);
			if at <= line {
				let group = groups.entry(row.partition.clone()).or_insert_with(|| CutGroup {
					partition: row.partition,
					rows: Vec::new(),
					keys: Vec::new(),
				});
				group.rows.push(row.row);
				group.keys.push(key);
			} else {
				next = Some(next.map_or(at, |due| due.min(at)));
				moved.push(BlockRow {
					due: at,
					..row
				});
			}
		}
		left.extend(put_rows(txn, self.operator, moved)?);
		self.arm(txn, next)?;
		Ok(Some(DueCut {
			groups: groups.into_values().collect(),
			emptied: self.emptied(txn, left),
		}))
	}

	fn emptied(&self, txn: &mut DeferredTransaction, left: impl IntoIterator<Item = Partition>) -> Vec<Partition> {
		left.into_iter()
			.filter(|partition| {
				!txn.operator_queue_holds(
					self.operator,
					KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
					partition,
				)
			})
			.collect()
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

#[cfg(test)]
mod tests;

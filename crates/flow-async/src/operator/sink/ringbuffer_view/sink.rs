// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use indexmap::IndexSet;
use reifydb_core::{
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff, Diffs},
		flow::OperatorCapability,
	},
	ring::Ring,
	state::timer::TimerKind,
};
use reifydb_flow::operator::source::decode_change_keeping;
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::{
	operator::{
		TimedOutput,
		join::column::JoinedColumnsBuilder,
		sink::{
			DurableSink,
			ringbuffer_view::{SinkRingBufferViewOperator, codec::sequence_ordered_runs},
		},
	},
	timer::Timer,
	transaction::deferred::DeferredTransaction,
};

impl DurableSink for SinkRingBufferViewOperator {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, txn: &mut DeferredTransaction, change: Change) -> Result<Change, ValueError> {
		let change = decode_change_keeping(txn, change, self.view.def().columns())?;
		let resolved = self.view.clone();
		let view = resolved.def();
		let mut ring = Ring::new(self.capacity);
		let mut touched: IndexSet<Option<Partition>> = IndexSet::new();
		let mut inserts: Vec<RecordBatch> = Vec::new();

		for diff in change.diffs.iter() {
			match diff {
				Diff::Insert {
					post,
					..
				} => inserts.push(post.clone()),
				Diff::Update {
					pre,
					post,
					..
				} => {
					self.flush_inserts(txn, view, &mut ring, &mut inserts, &mut touched)?;
					let mut replaced = self.partition_moves(txn, view, pre, post)?;
					replaced.sort_unstable();
					replaced.dedup();
					let kept: Vec<usize> = (0..post.num_rows())
						.filter(|row_idx| !replaced.contains(row_idx))
						.collect();
					if replaced.is_empty() {
						self.apply_ringbuffer_update(txn, view, pre, post, &mut touched)?;
					} else {
						self.apply_ringbuffer_update(
							txn,
							view,
							&JoinedColumnsBuilder::retain_rows(pre, &kept)?,
							&JoinedColumnsBuilder::retain_rows(post, &kept)?,
							&mut touched,
						)?;
						self.apply_ringbuffer_remove(
							txn,
							view,
							&mut ring,
							&JoinedColumnsBuilder::retain_rows(pre, &replaced)?,
							&mut touched,
						)?;
						inserts.push(JoinedColumnsBuilder::retain_rows(post, &replaced)?);
					}
				}
				Diff::Remove {
					pre,
					..
				} => {
					self.flush_inserts(txn, view, &mut ring, &mut inserts, &mut touched)?;
					self.apply_ringbuffer_remove(txn, view, &mut ring, pre, &mut touched)?
				}
			}
		}
		for run in sequence_ordered_runs(&inserts)? {
			self.apply_ringbuffer_insert(txn, view, &mut ring, &run, &mut touched)?;
		}

		self.save_ring(txn, &ring)?;
		let touched: Vec<Option<Partition>> = touched.into_iter().collect();
		self.sync_row_ttl_timer(txn, &touched)?;

		Ok(Change::from_flow(self.operator, change.version, Vec::new(), change.changed_at))
	}

	fn on_timer(&mut self, txn: &mut DeferredTransaction, timer: Timer) -> Result<Option<TimedOutput>, ValueError> {
		if timer.kind != TimerKind::RowTtl || self.ttl.is_none() {
			return Ok(None);
		}
		let partition = self.timer_partition(&timer.key)?;

		let evicted_any = self.evict_due(txn, partition, timer.due.to_millis())?;
		self.sync_row_ttl_timer(txn, &[partition])?;

		if evicted_any {
			return Ok(Some(TimedOutput::new(Diffs::new(), timer.due)));
		}
		Ok(None)
	}
}

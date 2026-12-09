// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use indexmap::IndexSet;
use reifydb_codec::row::view::Row;
use reifydb_core::{
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff, Diffs},
		flow::OperatorCapability,
	},
	ring::Ring,
	state::timer::TimerKind,
};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::{
	operator::{
		TimedOutput,
		sink::{
			DurableSink, decoded_input,
			ringbuffer_view::{SinkRingBufferViewOperator, codec::sequence_ordered_runs},
		},
	},
	timer::Timer,
	transaction::deferred::DeferredTransaction,
};

fn picked(rows: &[Row], picks: &[usize]) -> Vec<Row> {
	picks.iter().map(|&row_idx| rows[row_idx].clone()).collect()
}

impl DurableSink for SinkRingBufferViewOperator {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, txn: &mut DeferredTransaction, change: Change) -> Result<Change, ValueError> {
		let version = change.version;
		let changed_at = change.changed_at;
		let (layout, change) = decoded_input(
			txn,
			self.operator,
			self.input_layout.as_ref(),
			change,
			self.view.def().columns(),
		)?;
		let resolved = self.view.clone();
		let view = resolved.def();
		let mut ring = Ring::new(self.capacity);
		let mut touched: IndexSet<Option<Partition>> = IndexSet::new();
		let mut inserts: Vec<Vec<Row>> = Vec::new();

		for diff in change.diffs.iter() {
			match diff {
				Diff::Insert {
					post,
					..
				} => inserts.push(post.to_vec()),
				Diff::Update {
					pre,
					post,
					..
				} => {
					self.flush_inserts(txn, view, &mut ring, &layout, &mut inserts, &mut touched)?;
					let mut replaced = self.partition_moves(txn, view, &layout, pre, post)?;
					replaced.sort_unstable();
					replaced.dedup();
					let kept: Vec<usize> =
						(0..post.len()).filter(|row_idx| !replaced.contains(row_idx)).collect();
					if replaced.is_empty() {
						self.apply_ringbuffer_update(
							txn,
							view,
							&layout,
							pre,
							post,
							&mut touched,
						)?;
					} else {
						self.apply_ringbuffer_update(
							txn,
							view,
							&layout,
							&picked(pre, &kept),
							&picked(post, &kept),
							&mut touched,
						)?;
						self.apply_ringbuffer_remove(
							txn,
							view,
							&mut ring,
							&layout,
							&picked(pre, &replaced),
							&mut touched,
						)?;
						inserts.push(picked(post, &replaced));
					}
				}
				Diff::Remove {
					pre,
					..
				} => {
					self.flush_inserts(txn, view, &mut ring, &layout, &mut inserts, &mut touched)?;
					self.apply_ringbuffer_remove(txn, view, &mut ring, &layout, pre, &mut touched)?
				}
			}
		}
		for run in sequence_ordered_runs(&layout, &inserts)? {
			self.apply_ringbuffer_insert(txn, view, &mut ring, &layout, &run, &mut touched)?;
		}

		self.save_ring(txn, &ring)?;
		let touched: Vec<Option<Partition>> = touched.into_iter().collect();
		self.sync_row_ttl_timer(txn, &touched)?;

		Ok(Change::from_flow(self.operator, version, Vec::new(), changed_at))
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

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::Row;
use reifydb_flow::operator::sink::RowWrites;
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff, Diffs},
		flow::OperatorCapability,
	},
	ring::Ring,
};
use reifydb_value::error::ValueError;

use crate::{
	operator::{
		OperatorOutput,
		sink::{
			DurableSink, decoded_input,
			ringbuffer_view::{SinkRingBufferViewOperator, codec::sequence_ordered_runs},
			row_ttl::{RowTtl, source::KeySource},
		},
	},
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
		let mut writes = RowWrites::default();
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
					self.flush_inserts(txn, view, &mut ring, &layout, &mut inserts, &mut writes)?;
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
							&mut writes,
						)?;
					} else {
						self.apply_ringbuffer_update(
							txn,
							view,
							&layout,
							&picked(pre, &kept),
							&picked(post, &kept),
							&mut writes,
						)?;
						self.apply_ringbuffer_remove(
							txn,
							view,
							&mut ring,
							&layout,
							&picked(pre, &replaced),
						)?;
						inserts.push(picked(post, &replaced));
					}
				}
				Diff::Remove {
					pre,
					..
				} => {
					self.flush_inserts(txn, view, &mut ring, &layout, &mut inserts, &mut writes)?;
					self.apply_ringbuffer_remove(txn, view, &mut ring, &layout, pre)?
				}
			}
		}
		for run in sequence_ordered_runs(&layout, &inserts)? {
			self.apply_ringbuffer_insert(txn, view, &mut ring, &layout, &run, &mut writes)?;
		}

		self.save_ring(txn, &ring)?;
		if let Some(row_ttl) = &mut self.row_ttl {
			row_ttl.track(txn, writes)?;
		}

		Ok(Change::from_flow(self.operator, version, Vec::new(), changed_at))
	}

	fn on_timer(
		&mut self,
		txn: &mut DeferredTransaction,
		timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		let Some(row_ttl) = &mut self.row_ttl else {
			return Ok(None);
		};
		let Some(cut) = row_ttl.due_cut(txn, &timer)? else {
			return Ok(None);
		};
		if self.cut_due(txn, cut)? {
			return Ok(Some(OperatorOutput::all(Diffs::new(), timer.due)));
		}
		Ok(None)
	}

	fn row_keys(&self) -> Option<KeySource> {
		self.row_ttl.as_ref().map(RowTtl::keys)
	}
}

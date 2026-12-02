// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use arrow_array::RecordBatch;
use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{interface::change::Diff, internal_err, value::batch::encoded::from_encoded_bytes};
use reifydb_flow::operator::source::decode_dictionary_columns_except;
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{partition::Partition, row_number::RowNumber, system_columns::require_row_numbers},
};

use crate::operator::{
	host::HostContext,
	join::strategy::hash::decode::decode_runs,
	lookup::{
		operator::{LookupOperator, Output, Published, RE_EMIT_PAGE, Side},
		store::{ReadLedger, StoredRead},
	},
};

impl LookupOperator {
	pub(crate) fn flush_due(
		&mut self,
		host: &mut dyn HostContext,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		if self.waiting.is_empty() {
			return Ok(());
		}
		let now = host.now();
		let due: Vec<Partition> =
			self.waiting.iter().filter(|(_, at)| **at <= now).map(|(partition, _)| *partition).collect();
		if due.is_empty() {
			return Ok(());
		}
		let rows = host.lookup_read(self.config.storage, host.version(), &due)?;
		for (partition, right) in due.into_iter().zip(rows) {
			self.waiting.remove(&partition);
			self.re_emit(host, partition, right, result)?;
		}
		Ok(())
	}

	pub(crate) fn re_emit(
		&mut self,
		host: &mut dyn HostContext,
		partition: Partition,
		right: Option<(RowNumber, EncodedBytes)>,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let group = self.left_store.group_of(&Hash128(partition.0));
		let mut after = None;
		loop {
			let block = self.left_store.rows_for_group(host, group, after.as_ref(), RE_EMIT_PAGE)?;
			let Some((last, _)) = block.last() else {
				return Ok(());
			};
			let last = *last;
			let more = block.len() == RE_EMIT_PAGE;
			for run in decode_runs(host, &self.left_store, block)? {
				self.re_emit_run(host, &run, right.as_ref(), result)?;
			}
			if !more {
				return Ok(());
			}
			after = Some(last);
		}
	}

	fn re_emit_run(
		&mut self,
		host: &mut dyn HostContext,
		run: &RecordBatch,
		right: Option<&(RowNumber, EncodedBytes)>,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let numbers = require_row_numbers(run)?;
		let mut ledger = ReadLedger::read(host, numbers.iter().copied())?;
		let mut output = Output::default();
		for (left_idx, row) in numbers.iter().enumerate() {
			let Some(stored) = ledger.take(*row)? else {
				return internal_err!("lookup holds left row {} with no read", row.value());
			};
			if stored.holds(right) {
				ledger.store(*row, stored)?;
				continue;
			}
			let pre = output.published(left_idx, *row, stored.right());
			let post = output.published(left_idx, *row, right.cloned());
			ledger.store(*row, StoredRead::new(right, stored.key))?;
			output.publish(self.visible(pre), self.visible(post));
		}
		ledger.commit(host)?;
		let builder = self.builder(run.schema_ref());
		self.finish(host, output, Some((run, &builder)), Some((run, &builder)), result)
	}

	pub(crate) fn finish(
		&mut self,
		host: &mut dyn HostContext,
		mut output: Output,
		pre: Side<'_>,
		post: Side<'_>,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let cleared = mem::take(&mut output.cleared);
		let armed = mem::take(&mut output.armed);
		self.forget.move_rows(host, &cleared, &armed)?;
		let right = match output.right_rows.is_empty() {
			true => None,
			false => {
				let mut right = from_encoded_bytes(
					&self.config.shape,
					&output.right_numbers,
					&output.right_rows,
				)?;
				decode_dictionary_columns_except(&mut right, host, &self.config.right_kept)?;
				Some(right)
			}
		};
		let right = right.as_ref();
		for rows in &output.removed {
			if !rows.is_empty() {
				result.push(Diff::remove(self.joined(rows, pre, right)?));
			}
		}
		for (pre_rows, post_rows) in &output.updated {
			if !pre_rows.is_empty() {
				result.push(Diff::update(
					self.joined(pre_rows, pre, right)?,
					self.joined(post_rows, post, right)?,
				));
			}
		}
		for rows in &output.inserted {
			if !rows.is_empty() {
				result.push(Diff::insert(self.joined(rows, post, right)?));
			}
		}
		Ok(())
	}

	fn joined(
		&self,
		rows: &[Published],
		side: Side<'_>,
		right: Option<&RecordBatch>,
	) -> Result<RecordBatch, ValueError> {
		let Some((left, builder)) = side else {
			return internal_err!(
				"lookup published {} rows from a side its change does not carry",
				rows.len()
			);
		};
		let mut output_ids = Vec::with_capacity(rows.len());
		let mut left_indices = Vec::with_capacity(rows.len());
		let mut right_indices = Vec::with_capacity(rows.len());
		for row in rows {
			match *row {
				Published::Matched {
					left_idx,
					output_id,
					right,
				} => {
					output_ids.push(output_id);
					left_indices.push(left_idx);
					right_indices.push(right);
				}
				Published::Unmatched {
					left_idx,
					output_id,
				} => {
					output_ids.push(output_id);
					left_indices.push(left_idx);
				}
			}
		}
		match (rows[0], right) {
			(
				Published::Matched {
					..
				},
				Some(right),
			) => builder.join_pairs(&output_ids, left, &left_indices, right, &right_indices),
			(
				Published::Matched {
					..
				},
				None,
			) => internal_err!("lookup matched {} rows without a decoded right side", rows.len()),
			(
				Published::Unmatched {
					..
				},
				_,
			) => builder.unmatched_left(&output_ids, left, &left_indices, &self.config.right_schema),
		}
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, layout::RowLayout, pod::EncodedPodRow, view::Row},
};
use reifydb_core::{
	interface::{
		catalog::{column::view_layout, view::View},
		change::Diff,
	},
	key::operator::state::GroupStateKey,
	ring::Ring,
};
use reifydb_flow::{
	operator::sink::{
		RowWrite, RowWrites, encode_rows, sink_rows, table::dictionary::dictionary_encode_view_columns,
	},
	txn::Emit,
	writer::ring::{FlowRingWriter, RingMetadata},
};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber},
};

use crate::{
	operator::sink::ringbuffer_view::{
		Placed, SinkRingBufferViewOperator,
		codec::{encode_u64, stored_rows, with_sequence},
	},
	transaction::deferred::DeferredTransaction,
};

impl SinkRingBufferViewOperator {
	#[inline]
	pub(crate) fn apply_ringbuffer_insert(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		ring: &mut Ring,
		layout: &RowLayout,
		post: &[Row],
		writes: &mut RowWrites,
	) -> Result<(), ValueError> {
		if post.is_empty() {
			return Ok(());
		}
		let coerced = sink_rows(
			&mut self.plan,
			&self.view.fully_qualified_name(),
			layout,
			post,
			view.columns(),
			&self.runtime_context,
		)?;
		let dict_encoded =
			dictionary_encode_view_columns(txn, view.columns(), &coerced.values, &mut self.known_ids)?;
		let source = dict_encoded.as_deref().unwrap_or(&coerced.values);
		let row_numbers = coerced.row_numbers()?;
		let encoded = encode_rows(&self.shape, view.columns(), source, &coerced, None)?;

		let first = RingMetadata::new(&mut *txn, self.storage).reserve(&*self, source.len())?;
		let mut placed: Vec<Placed> = Vec::with_capacity(source.len());
		let groups = self.partition_groups(txn, source)?;
		let kept: Vec<(Option<Partition>, &[usize])> = groups
			.iter()
			.map(|(partition, rows)| {
				(partition.clone(), &rows[rows.len().saturating_sub(self.capacity as usize)..])
			})
			.collect();
		let requests: Vec<(Option<Partition>, Vec<RowNumber>)> = kept
			.iter()
			.map(|(partition, rows)| {
				(
					partition.clone(),
					rows.iter().map(|&row_idx| RowNumber(first + row_idx as u64)).collect(),
				)
			})
			.collect();
		let placements = RingMetadata::new(&mut *txn, self.storage).place(&*self, ring, &requests)?;
		for ((partition, kept), placements) in kept.into_iter().zip(placements) {
			for (&row_idx, placement) in kept.iter().zip(placements) {
				placed.push(Placed {
					row_idx,
					partition: partition.clone(),
					row: placement.row,
					evicted: placement.evicted,
				});
			}
		}

		let victims: Vec<(Option<Partition>, RowNumber)> = placed
			.iter()
			.filter_map(|placed| {
				placed.evicted.as_ref().map(|evicted| (placed.partition.clone(), evicted.row))
			})
			.collect();
		let mut removes = Vec::with_capacity(victims.len() * 2);
		self.release_rows(txn, &victims, &mut removes)?;
		self.state_remove(txn, &removes)?;
		if !victims.is_empty() {
			let victim_keys =
				victims.iter().map(|(partition, row)| self.rb_key(*row, partition.clone())).collect();
			FlowRingWriter::new(&mut *txn).delete(victim_keys)?;
		}

		let mut sets: Vec<(GroupStateKey, EncodedPodRow)> = Vec::with_capacity(placed.len() * 2);
		let mut row_keys: Vec<EncodedKey> = Vec::with_capacity(placed.len());
		let mut values: Vec<EncodedBytes> = Vec::with_capacity(placed.len());
		let mut fresh: Vec<usize> = Vec::new();
		let mut fresh_rows: Vec<RowNumber> = Vec::new();
		let mut evicting: Vec<usize> = Vec::new();
		let mut evicting_rows: Vec<RowNumber> = Vec::new();
		let mut victim_rows: Vec<RowNumber> = Vec::new();
		let mut placed_rows: Vec<(Option<Partition>, RowNumber)> = Vec::with_capacity(placed.len());
		let mut evicted_rows: Vec<EncodedBytes> = Vec::new();
		for placed in placed {
			let source_rn = row_numbers[placed.row_idx];
			sets.push((self.forward_key(source_rn), encode_u64(placed.row.0, "RingBufferForward")?));
			sets.push((
				self.row_entry_key(placed.partition.clone(), placed.row),
				encode_u64(source_rn.0, "RingBufferRowEntry")?,
			));
			row_keys.push(self.rb_key(placed.row, placed.partition.clone()));
			placed_rows.push((placed.partition, placed.row));
			values.push(with_sequence(encoded[placed.row_idx].clone(), placed.row.0));
			match placed.evicted {
				Some(evicted) => {
					evicting.push(placed.row_idx);
					evicting_rows.push(placed.row);
					victim_rows.push(evicted.row);
					evicted_rows.push(evicted.bytes);
				}
				None => {
					fresh.push(placed.row_idx);
					fresh_rows.push(placed.row);
				}
			}
		}
		self.state_set(txn, sets)?;
		if self.row_ttl.is_some() {
			for (key, (bytes, (partition, row))) in row_keys.iter().zip(values.iter().zip(&placed_rows)) {
				writes.changes.push(RowWrite::of(partition.clone(), *row, key.clone(), bytes, None));
			}
		}
		FlowRingWriter::new(&mut *txn).insert(row_keys, values)?;

		let coerced = coerced.with_values(dict_encoded);
		if !fresh.is_empty() {
			txn.emit(view.id(), fresh.len(), |_| {
				let mut rows = coerced.retain(&fresh);
				rows.set_row_numbers(&fresh_rows);
				Ok(Diff::insert(rows.emitted(view.columns(), &view_layout(view)?)))
			})?;
		}
		if !evicting.is_empty() {
			txn.emit(view.id(), victim_rows.len(), |_| {
				Ok(Diff::remove(stored_rows(
					&view_layout(view)?,
					&self.shape,
					&victim_rows,
					&evicted_rows,
				)))
			})?;
			txn.emit(view.id(), evicting.len(), |_| {
				let mut rows = coerced.retain(&evicting);
				rows.set_row_numbers(&evicting_rows);
				Ok(Diff::insert(rows.emitted(view.columns(), &view_layout(view)?)))
			})?;
		}
		Ok(())
	}
}

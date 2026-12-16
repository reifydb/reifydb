// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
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
	operator::sink::{partition::partition_rows, sink_rows, table::dictionary::dictionary_lookup_view_columns},
	txn::Emit,
	writer::ring::{FlowRingWriter, RingMetadata},
};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber},
};

use crate::{operator::sink::ringbuffer_view::SinkRingBufferViewOperator, transaction::deferred::DeferredTransaction};

impl SinkRingBufferViewOperator {
	#[inline]
	pub(crate) fn apply_ringbuffer_remove(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		ring: &mut Ring,
		layout: &RowLayout,
		pre: &[Row],
	) -> Result<(), ValueError> {
		if pre.is_empty() {
			return Ok(());
		}
		let coerced = sink_rows(
			&mut self.plan,
			&self.view.fully_qualified_name(),
			layout,
			pre,
			view.columns(),
			&self.runtime_context,
		)?;
		let dict_encoded =
			dictionary_lookup_view_columns(txn, view.columns(), &coerced.values, &mut self.known_ids)?;
		let source = dict_encoded.as_deref().unwrap_or(&coerced.values);
		let row_numbers = coerced.row_numbers()?;
		let partitions: Option<Vec<Partition>> = if self.is_partitioned() {
			Some(partition_rows(txn, &self.partition_layout, source)?.rows)
		} else {
			None
		};
		let forwards = self.forwards(txn, &row_numbers)?;
		let mut seen: HashSet<RowNumber> = HashSet::with_capacity(row_numbers.len());
		let mut found: Vec<(usize, RowNumber, Option<Partition>)> = Vec::with_capacity(row_numbers.len());
		let mut removes: Vec<GroupStateKey> = Vec::with_capacity(row_numbers.len() * 2);
		for (row_idx, (&source_rn, forward)) in row_numbers.iter().zip(forwards).enumerate() {
			let Some(storage_rn) = forward else {
				continue;
			};
			if !seen.insert(source_rn) {
				continue;
			}
			let partition = partitions.as_ref().map(|partitions| partitions[row_idx].clone());
			removes.push(self.forward_key(source_rn));
			removes.push(self.row_entry_key(partition.clone(), storage_rn));
			found.push((row_idx, storage_rn, partition));
		}

		let mut grouped: Vec<(Option<Partition>, Vec<(usize, RowNumber)>)> = Vec::new();
		for (row_idx, storage_rn, partition) in found {
			match grouped.iter_mut().find(|(group, _)| *group == partition) {
				Some((_, rows)) => rows.push((row_idx, storage_rn)),
				None => grouped.push((partition, vec![(row_idx, storage_rn)])),
			}
		}
		let requests: Vec<(Option<Partition>, Vec<RowNumber>)> = grouped
			.iter()
			.map(|(partition, rows)| (partition.clone(), rows.iter().map(|(_, rn)| *rn).collect()))
			.collect();
		let released = RingMetadata::new(&mut *txn, self.storage).release(self, ring, &requests)?;
		let mut applied: Vec<(usize, RowNumber)> = Vec::with_capacity(row_numbers.len());
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(row_numbers.len());
		for ((partition, rows), removed) in grouped.into_iter().zip(released) {
			for ((row_idx, storage_rn), removed) in rows.into_iter().zip(removed) {
				if removed.is_none() {
					continue;
				}
				keys.push(self.rb_key(storage_rn, partition.clone()));
				applied.push((row_idx, storage_rn));
			}
		}
		if !keys.is_empty() {
			FlowRingWriter::new(&mut *txn).delete(keys)?;
		}
		applied.sort_unstable();
		self.state_remove(txn, &removes)?;
		if !applied.is_empty() {
			let (picks, stored): (Vec<usize>, Vec<RowNumber>) = applied.into_iter().unzip();
			txn.emit(view.id(), picks.len(), |_| {
				let mut rows = coerced.with_values(dict_encoded).retain(&picks);
				rows.set_row_numbers(&stored);
				Ok(Diff::remove(rows.emitted(view.columns(), &view_layout(view)?)))
			})?;
		}
		Ok(())
	}
}

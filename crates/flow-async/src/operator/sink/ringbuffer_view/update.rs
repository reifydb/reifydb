// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::{EncodedBytes, read_storage_time},
		layout::RowLayout,
		ringbuffer::EncodedRingBufferRow,
		view::Row,
	},
};
use reifydb_core::{
	interface::{
		catalog::{column::view_layout, view::View},
		change::Diff,
	},
	internal_err,
};
use reifydb_flow::{
	operator::sink::{
		RowWrite, RowWrites, encode_rows,
		partition::{partition_rows, resolve_partitions_flow},
		sink_rows,
		table::dictionary::{
			dictionary_encode_view_columns, dictionary_lookup_partition_columns,
			dictionary_lookup_view_columns,
		},
	},
	txn::{Emit, FlowGet},
	writer::ring::FlowRingWriter,
};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber, system_columns::SystemColumn},
};

use crate::{
	operator::sink::ringbuffer_view::{SinkRingBufferViewOperator, codec::with_sequence},
	transaction::deferred::DeferredTransaction,
};

impl SinkRingBufferViewOperator {
	#[inline]
	pub(crate) fn apply_ringbuffer_update(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		layout: &RowLayout,
		pre: &[Row],
		post: &[Row],
		writes: &mut RowWrites,
	) -> Result<(), ValueError> {
		if pre.len() != post.len() {
			return internal_err!(
				"ringbuffer update has {} pre rows but {} post rows",
				pre.len(),
				post.len()
			);
		}
		if post.is_empty() {
			return Ok(());
		}
		let coerced_pre = sink_rows(
			&mut self.plan,
			&self.view.fully_qualified_name(),
			layout,
			pre,
			view.columns(),
			&self.runtime_context,
		)?;
		let coerced_post = sink_rows(
			&mut self.plan,
			&self.view.fully_qualified_name(),
			layout,
			post,
			view.columns(),
			&self.runtime_context,
		)?;
		if self.is_partitioned() {
			dictionary_lookup_partition_columns(
				txn,
				view.columns(),
				self.partition_layout.indices(),
				&coerced_pre.values,
				&mut self.known_ids,
			)?;
		}
		let dict_post =
			dictionary_encode_view_columns(txn, view.columns(), &coerced_post.values, &mut self.known_ids)?;
		let source_post = dict_post.as_deref().unwrap_or(&coerced_post.values);
		let pre_row_numbers = coerced_pre.row_numbers()?;
		let post_partitions: Option<Vec<Partition>> = if self.is_partitioned() {
			let post_parts = partition_rows(txn, &self.partition_layout, source_post)?;
			resolve_partitions_flow(
				txn,
				self.storage.into(),
				&post_parts.distinct,
				&mut self.verified_partitions,
			)?;
			Some(post_parts.rows)
		} else {
			None
		};

		let mut applied: Vec<usize> = Vec::with_capacity(post.len());
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(post.len());
		let mut stored_at: Vec<(Option<Partition>, RowNumber)> = Vec::with_capacity(post.len());
		for (row_idx, forward) in self.forwards(txn, &pre_row_numbers)?.into_iter().enumerate() {
			let partition = post_partitions.as_ref().map(|partitions| partitions[row_idx].clone());
			let Some(storage_rn) = forward else {
				continue;
			};
			keys.push(self.rb_key(storage_rn, partition.clone()));
			applied.push(row_idx);
			stored_at.push((partition, storage_rn));
		}
		let stored = txn.get(&keys)?;
		let mut created: Vec<_> = (0..coerced_post.len())
			.map_while(|row_idx| coerced_post.datetime(row_idx, SystemColumn::CreatedAt))
			.collect();
		let mut sequences: Vec<u64> = Vec::with_capacity(applied.len());
		for (&row_idx, row) in applied.iter().zip(&stored) {
			let row = row.as_ref().map(EncodedRingBufferRow::view);
			if let (Some(stamp), Some(slot)) =
				(row.map(|row| row.created_at()).filter(|c| !c.is_epoch()), created.get_mut(row_idx))
			{
				*slot = stamp;
			}
			sequences.push(row.map_or(0, |row| row.sequence()));
		}
		let encoded = encode_rows(&self.shape, view.columns(), source_post, &coerced_post, Some(&created))?;
		let rows: Vec<EncodedBytes> = applied
			.iter()
			.zip(sequences)
			.map(|(&row_idx, sequence)| with_sequence(encoded[row_idx].clone(), sequence))
			.collect();
		if self.row_ttl.is_some() {
			for (((key, bytes), (partition, row)), stored) in
				keys.iter().zip(&rows).zip(&stored_at).zip(&stored)
			{
				let previous = stored.as_ref().and_then(|stored| read_storage_time(stored));
				writes.changes.push(RowWrite::of(
					partition.clone(),
					*row,
					key.clone(),
					bytes,
					previous,
				));
			}
		}
		if !keys.is_empty() {
			FlowRingWriter::new(&mut *txn).update(keys, rows)?;
		}
		if !applied.is_empty() {
			let known = &mut self.known_ids;
			txn.emit(view.id(), applied.len(), |txn| {
				let ids_pre = dictionary_lookup_view_columns(
					txn,
					view.columns(),
					&coerced_pre.values,
					known,
				)?;
				let coerced_pre = coerced_pre.with_values(ids_pre);
				let coerced_post = coerced_post.with_values(dict_post);
				let emit = view_layout(view)?;
				let stored: Vec<RowNumber> = stored_at.iter().map(|&(_, row)| row).collect();
				let mut pre_rows = coerced_pre.retain(&applied);
				pre_rows.set_row_numbers(&stored);
				let mut post_rows = coerced_post.retain(&applied);
				post_rows.set_row_numbers(&stored);
				Ok(Diff::update(
					pre_rows.emitted(view.columns(), &emit),
					post_rows.emitted(view.columns(), &emit),
				))
			})?;
		}
		Ok(())
	}

	pub(crate) fn partition_moves(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		layout: &RowLayout,
		pre: &[Row],
		post: &[Row],
	) -> Result<Vec<usize>, ValueError> {
		if !self.is_partitioned() || post.is_empty() {
			return Ok(Vec::new());
		}
		let coerced_pre = sink_rows(
			&mut self.plan,
			&self.view.fully_qualified_name(),
			layout,
			pre,
			view.columns(),
			&self.runtime_context,
		)?;
		let coerced_post = sink_rows(
			&mut self.plan,
			&self.view.fully_qualified_name(),
			layout,
			post,
			view.columns(),
			&self.runtime_context,
		)?;
		let dict_pre = dictionary_lookup_partition_columns(
			txn,
			view.columns(),
			self.partition_layout.indices(),
			&coerced_pre.values,
			&mut self.known_ids,
		)?;
		let dict_post =
			dictionary_encode_view_columns(txn, view.columns(), &coerced_post.values, &mut self.known_ids)?;
		let pre_parts = partition_rows(
			txn,
			&self.partition_layout,
			dict_pre.as_deref().unwrap_or(&coerced_pre.values),
		)?;
		let post_parts = partition_rows(
			txn,
			&self.partition_layout,
			dict_post.as_deref().unwrap_or(&coerced_post.values),
		)?;
		Ok(pre_parts
			.rows
			.iter()
			.zip(&post_parts.rows)
			.enumerate()
			.filter(|(_, (pre_partition, post_partition))| pre_partition != post_partition)
			.map(|(row_idx, _)| row_idx)
			.collect())
	}
}

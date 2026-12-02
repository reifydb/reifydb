// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use arrow_array::RecordBatch;
use indexmap::IndexSet;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow, ringbuffer::EncodedRingBufferRow},
};
use reifydb_core::{
	interface::{catalog::view::View, change::Diff},
	internal_err,
	key::operator::state::GroupStateKey,
	ring::Ring,
	value::batch::encoded::from_encoded_bytes,
};
use reifydb_flow::{
	operator::sink::{
		SourceRowEncoder, coerce_columns,
		partition::{partition_batch, resolve_partitions_flow},
		shape_field_columns,
		table::{
			dictionary_encode_view_columns, dictionary_lookup_partition_columns,
			dictionary_lookup_view_columns,
		},
	},
	txn::{Emit, FlowGet},
	writer::ring::{FlowRingWriter, RingMetadata},
};
use reifydb_value::{
	error::ValueError,
	value::{
		partition::Partition,
		row_number::RowNumber,
		system_columns::{created_at, require_row_numbers},
	},
};

use crate::{
	operator::{
		join::column::JoinedColumnsBuilder,
		sink::ringbuffer_view::{
			Placed, SinkRingBufferViewOperator,
			codec::{encode_u64, with_sequence},
		},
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
		post: &RecordBatch,
		touched: &mut IndexSet<Option<Partition>>,
	) -> Result<(), ValueError> {
		if post.num_rows() == 0 {
			return Ok(());
		}
		let coerced = coerce_columns(post, view.columns(), &self.runtime_context)?;
		let dict_encoded = dictionary_encode_view_columns(txn, view, &coerced)?;
		let source = dict_encoded.as_ref().unwrap_or(&coerced);
		let field_columns = shape_field_columns(source, &self.shape);
		let encoder = SourceRowEncoder::new(source, &self.shape, &field_columns)?;
		let row_numbers = require_row_numbers(source)?;
		let encoded = encoder.encode_all()?;

		let first = RingMetadata::new(&mut *txn, self.storage).reserve(&*self, source.num_rows())?;
		let mut placed: Vec<Placed> = Vec::with_capacity(source.num_rows());
		let groups = self.partition_groups(txn, view, source)?;
		let kept: Vec<(Option<Partition>, &[usize])> = groups
			.iter()
			.map(|(partition, rows)| {
				(*partition, &rows[rows.len().saturating_sub(self.capacity as usize)..])
			})
			.collect();
		let requests: Vec<(Option<Partition>, Vec<RowNumber>)> = kept
			.iter()
			.map(|(partition, rows)| {
				(*partition, rows.iter().map(|&row_idx| RowNumber(first + row_idx as u64)).collect())
			})
			.collect();
		let placements = RingMetadata::new(&mut *txn, self.storage).place(&*self, ring, &requests)?;
		for ((partition, kept), placements) in kept.into_iter().zip(placements) {
			touched.insert(partition);
			for (&row_idx, placement) in kept.iter().zip(placements) {
				placed.push(Placed {
					row_idx,
					partition,
					row: placement.row,
					evicted: placement.evicted,
				});
			}
		}

		let victims: Vec<(Option<Partition>, RowNumber)> = placed
			.iter()
			.filter_map(|placed| placed.evicted.as_ref().map(|evicted| (placed.partition, evicted.row)))
			.collect();
		let mut removes = Vec::with_capacity(victims.len() * 2);
		self.release_rows(txn, &victims, &mut removes)?;
		self.state_remove(txn, &removes)?;
		if !victims.is_empty() {
			let victim_keys = victims.iter().map(|&(partition, row)| self.rb_key(row, partition)).collect();
			FlowRingWriter::new(&mut *txn).delete(victim_keys)?;
		}

		let mut sets: Vec<(GroupStateKey, EncodedPodRow)> = Vec::with_capacity(placed.len() * 2);
		let mut row_keys: Vec<EncodedKey> = Vec::with_capacity(placed.len());
		let mut values: Vec<EncodedBytes> = Vec::with_capacity(placed.len());
		let mut fresh: Vec<usize> = Vec::new();
		let mut evicting: Vec<usize> = Vec::new();
		let mut victim_rows: Vec<RowNumber> = Vec::new();
		let mut evicted_rows: Vec<EncodedBytes> = Vec::new();
		for placed in placed {
			let source_rn = row_numbers[placed.row_idx];
			sets.push((self.forward_key(source_rn), encode_u64(placed.row.0, "RingBufferForward")?));
			sets.push((
				self.row_entry_key(placed.partition, placed.row),
				encode_u64(source_rn.0, "RingBufferRowEntry")?,
			));
			row_keys.push(self.rb_key(placed.row, placed.partition));
			values.push(with_sequence(encoded[placed.row_idx].clone(), placed.row.0));
			match placed.evicted {
				Some(evicted) => {
					evicting.push(placed.row_idx);
					victim_rows.push(evicted.row);
					evicted_rows.push(evicted.bytes);
				}
				None => fresh.push(placed.row_idx),
			}
		}
		self.state_set(txn, sets)?;
		FlowRingWriter::new(&mut *txn).insert(row_keys, values)?;

		if !fresh.is_empty() {
			txn.emit(view.id(), Diff::insert(JoinedColumnsBuilder::retain_rows(&coerced, &fresh)?))?;
		}
		if !evicting.is_empty() {
			txn.emit(
				view.id(),
				Diff::remove(from_encoded_bytes(&self.shape, &victim_rows, &evicted_rows)?),
			)?;
			txn.emit(view.id(), Diff::insert(JoinedColumnsBuilder::retain_rows(&coerced, &evicting)?))?;
		}
		Ok(())
	}

	#[inline]
	pub(crate) fn apply_ringbuffer_update(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		pre: &RecordBatch,
		post: &RecordBatch,
		touched: &mut IndexSet<Option<Partition>>,
	) -> Result<(), ValueError> {
		if pre.num_rows() != post.num_rows() {
			return internal_err!(
				"ringbuffer update has {} pre rows but {} post rows",
				pre.num_rows(),
				post.num_rows()
			);
		}
		if post.num_rows() == 0 {
			return Ok(());
		}
		let coerced_pre = coerce_columns(pre, view.columns(), &self.runtime_context)?;
		let coerced_post = coerce_columns(post, view.columns(), &self.runtime_context)?;
		let dict_pre = if self.is_partitioned() {
			dictionary_lookup_partition_columns(txn, view, &self.partition_indices, &coerced_pre)?
		} else {
			None
		};
		let dict_post = dictionary_encode_view_columns(txn, view, &coerced_post)?;
		let source_pre = dict_pre.as_ref().unwrap_or(&coerced_pre);
		let source_post = dict_post.as_ref().unwrap_or(&coerced_post);
		let pre_row_numbers = require_row_numbers(source_pre)?;
		let post_partitions: Option<Vec<Partition>> = if self.is_partitioned() {
			let post_parts = partition_batch(view, &self.partition_indices, source_post)?;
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

		let mut applied: Vec<usize> = Vec::with_capacity(post.num_rows());
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(post.num_rows());
		for (row_idx, forward) in self.forwards(txn, pre_row_numbers)?.into_iter().enumerate() {
			let partition = post_partitions.as_ref().map(|partitions| partitions[row_idx]);
			touched.insert(partition);
			let Some(storage_rn) = forward else {
				continue;
			};
			keys.push(self.rb_key(storage_rn, partition));
			applied.push(row_idx);
		}
		let stored = txn.get(&keys)?;
		let mut created = created_at(source_post)?.to_vec();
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
		let field_columns = shape_field_columns(source_post, &self.shape);
		let encoded = SourceRowEncoder::new(source_post, &self.shape, &field_columns)?
			.with_created_at(&created)
			.encode_all()?;
		let rows: Vec<EncodedBytes> = applied
			.iter()
			.zip(sequences)
			.map(|(&row_idx, sequence)| with_sequence(encoded[row_idx].clone(), sequence))
			.collect();
		if !keys.is_empty() {
			FlowRingWriter::new(&mut *txn).update(keys, rows)?;
		}
		if !applied.is_empty() {
			txn.emit(
				view.id(),
				Diff::update(
					JoinedColumnsBuilder::retain_rows(&coerced_pre, &applied)?,
					JoinedColumnsBuilder::retain_rows(&coerced_post, &applied)?,
				),
			)?;
		}
		Ok(())
	}

	pub(crate) fn partition_moves(
		&self,
		txn: &mut DeferredTransaction,
		view: &View,
		pre: &RecordBatch,
		post: &RecordBatch,
	) -> Result<Vec<usize>, ValueError> {
		if !self.is_partitioned() || post.num_rows() == 0 {
			return Ok(Vec::new());
		}
		let coerced_pre = coerce_columns(pre, view.columns(), &self.runtime_context)?;
		let coerced_post = coerce_columns(post, view.columns(), &self.runtime_context)?;
		let dict_pre = dictionary_lookup_partition_columns(txn, view, &self.partition_indices, &coerced_pre)?;
		let dict_post = dictionary_encode_view_columns(txn, view, &coerced_post)?;
		let pre_parts =
			partition_batch(view, &self.partition_indices, dict_pre.as_ref().unwrap_or(&coerced_pre))?;
		let post_parts =
			partition_batch(view, &self.partition_indices, dict_post.as_ref().unwrap_or(&coerced_post))?;
		Ok(pre_parts
			.rows
			.iter()
			.zip(&post_parts.rows)
			.enumerate()
			.filter(|(_, (pre_partition, post_partition))| pre_partition != post_partition)
			.map(|(row_idx, _)| row_idx)
			.collect())
	}

	#[inline]
	pub(crate) fn apply_ringbuffer_remove(
		&self,
		txn: &mut DeferredTransaction,
		view: &View,
		ring: &mut Ring,
		pre: &RecordBatch,
		touched: &mut IndexSet<Option<Partition>>,
	) -> Result<(), ValueError> {
		if pre.num_rows() == 0 {
			return Ok(());
		}
		let coerced = coerce_columns(pre, view.columns(), &self.runtime_context)?;
		let dict_encoded = dictionary_lookup_view_columns(txn, view, &coerced)?;
		let source = dict_encoded.as_ref().unwrap_or(&coerced);
		let row_numbers = require_row_numbers(&coerced)?;
		let partitions: Option<Vec<Partition>> = if self.is_partitioned() {
			Some(partition_batch(view, &self.partition_indices, source)?.rows)
		} else {
			None
		};
		let forwards = self.forwards(txn, row_numbers)?;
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
			let partition = partitions.as_ref().map(|partitions| partitions[row_idx]);
			touched.insert(partition);
			removes.push(self.forward_key(source_rn));
			removes.push(self.row_entry_key(partition, storage_rn));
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
			.map(|(partition, rows)| (*partition, rows.iter().map(|(_, rn)| *rn).collect()))
			.collect();
		let released = RingMetadata::new(&mut *txn, self.storage).release(self, ring, &requests)?;
		let mut applied: Vec<usize> = Vec::with_capacity(row_numbers.len());
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(row_numbers.len());
		for ((partition, rows), removed) in grouped.into_iter().zip(released) {
			for ((row_idx, storage_rn), removed) in rows.into_iter().zip(removed) {
				if removed.is_none() {
					continue;
				}
				keys.push(self.rb_key(storage_rn, partition));
				applied.push(row_idx);
			}
		}
		if !keys.is_empty() {
			FlowRingWriter::new(&mut *txn).delete(keys)?;
		}
		applied.sort_unstable();
		self.state_remove(txn, &removes)?;
		if !applied.is_empty() {
			txn.emit(view.id(), Diff::remove(JoinedColumnsBuilder::retain_rows(&coerced, &applied)?))?;
		}
		Ok(())
	}
}

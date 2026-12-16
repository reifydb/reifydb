// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::{EncodedBytes, read_storage_time},
		layout::RowLayout,
		pod::EncodedPodRow,
		ringbuffer::EncodedRingBufferRow,
		shape::RowShape,
		view::{Row, RowBase, RowSlot},
	},
};
use reifydb_core::{
	interface::{
		catalog::{column::view_layout, view::View},
		change::Diff,
	},
	internal_err,
	key::operator::state::GroupStateKey,
	ring::Ring,
};
use reifydb_flow::{
	operator::sink::{
		RowWrite, RowWrites, encode_rows,
		partition::{partition_rows, resolve_partitions_flow},
		sink_rows,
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
		Value, partition::Partition, row_number::RowNumber, system_columns::SystemColumn, value_type::ValueType,
	},
};
use smallvec::{SmallVec, smallvec};

use crate::{
	operator::sink::ringbuffer_view::{
		Placed, SinkRingBufferViewOperator,
		codec::{encode_u64, with_sequence},
	},
	transaction::deferred::DeferredTransaction,
};

pub(crate) fn stored_rows(
	layout: &RowLayout,
	shape: &RowShape,
	row_numbers: &[RowNumber],
	bytes: &[EncodedBytes],
) -> Vec<Row> {
	let mut overlay: Vec<(usize, Option<ValueType>)> = layout
		.columns()
		.iter()
		.filter_map(|column| match column.slot {
			RowSlot::Overlay(index) => Some((
				usize::from(index),
				match column.name == SystemColumn::RowNumbers.name() {
					true => None,
					false => Some(column.field_type.value_type.clone()),
				},
			)),
			_ => None,
		})
		.collect();
	overlay.sort_by_key(|(index, _)| *index);
	row_numbers
		.iter()
		.zip(bytes)
		.map(|(row_number, bytes)| {
			let values: SmallVec<[Value; 2]> = overlay
				.iter()
				.map(|(_, value_type)| match value_type {
					None => Value::Uint64(row_number.0),
					Some(value_type) => Value::none_of(value_type.clone()),
				})
				.collect();
			Row::new(smallvec![RowBase::new(bytes.clone(), shape.clone(), *row_number)], values)
		})
		.collect()
}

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
			&self.view.fully_qualified_name(),
			layout,
			post,
			view.columns(),
			&self.runtime_context,
		)?;
		let dict_encoded = dictionary_encode_view_columns(txn, view.columns(), &coerced.values)?;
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
			&self.view.fully_qualified_name(),
			layout,
			pre,
			view.columns(),
			&self.runtime_context,
		)?;
		let coerced_post = sink_rows(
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
			)?;
		}
		let dict_post = dictionary_encode_view_columns(txn, view.columns(), &coerced_post.values)?;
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
			txn.emit(view.id(), applied.len(), |txn| {
				let ids_pre = dictionary_lookup_view_columns(txn, view.columns(), &coerced_pre.values)?;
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
		&self,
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
			&self.view.fully_qualified_name(),
			layout,
			pre,
			view.columns(),
			&self.runtime_context,
		)?;
		let coerced_post = sink_rows(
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
		)?;
		let dict_post = dictionary_encode_view_columns(txn, view.columns(), &coerced_post.values)?;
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

	#[inline]
	pub(crate) fn apply_ringbuffer_remove(
		&self,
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
			&self.view.fully_qualified_name(),
			layout,
			pre,
			view.columns(),
			&self.runtime_context,
		)?;
		let dict_encoded = dictionary_lookup_view_columns(txn, view.columns(), &coerced.values)?;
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

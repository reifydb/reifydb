// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
use reifydb_core::{
	interface::{
		catalog::{column::view_layout, object::ObjectId},
		change::Diff,
	},
	internal_err,
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, system_columns::SystemColumn},
};
use tracing::instrument;

use crate::{
	error::FlowSinkError,
	operator::sink::{
		RowWrite, RowWrites, encode_rows,
		partition::{partition_rows, resolve_partitions_flow},
		sink_rows, stored_created_at,
		table::{
			TableSink,
			created_at::{cached_created_at, remember_created_at},
			dictionary::{
				dictionary_encode_view_columns, dictionary_lookup_partition_columns,
				dictionary_lookup_view_columns, value_sort_runs,
			},
		},
	},
	txn::{Emit, FlowStorageTransaction, Intern},
	writer::table::FlowTableWriter,
};

impl TableSink {
	#[inline]
	#[instrument(name = "flow::operator::sink::view::update", level = "debug", skip_all, fields(rows = post.len()))]
	pub(crate) fn apply_update<T: FlowStorageTransaction + Emit + Intern>(
		&mut self,
		txn: &mut T,
		layout: &RowLayout,
		pre: &[Row],
		post: &[Row],
		writes: &mut RowWrites,
	) -> Result<(), ValueError> {
		if pre.is_empty() && post.is_empty() {
			return Ok(());
		}
		let rows_pre = sink_rows(
			&mut self.plan,
			&self.object,
			layout,
			pre,
			self.view.columns(),
			&self.runtime_context,
		)?;
		let rows_post = sink_rows(
			&mut self.plan,
			&self.object,
			layout,
			post,
			self.view.columns(),
			&self.runtime_context,
		)?;
		let dict_pre = if self.is_partitioned() {
			dictionary_lookup_partition_columns(
				txn,
				self.view.columns(),
				self.partition_layout.indices(),
				&rows_pre.values,
				&mut self.known_ids,
			)?
		} else {
			None
		};
		let dict_post = dictionary_encode_view_columns(
			txn,
			self.view.columns(),
			&rows_post.values,
			&mut self.known_ids,
		)?;
		let source_pre = dict_pre.as_deref().unwrap_or(&rows_pre.values);
		let source_post = dict_post.as_deref().unwrap_or(&rows_post.values);
		let row_count = source_post.len();
		let (pre_row_numbers, post_row_numbers) = (rows_pre.row_numbers()?, rows_post.row_numbers()?);
		let mut pre_runs = value_sort_runs(txn, &self.sort, self.view.columns(), &rows_pre.values)?.into_iter();
		let mut post_runs =
			value_sort_runs(txn, &self.sort, self.view.columns(), &rows_post.values)?.into_iter();
		let partitions = if self.is_partitioned() {
			let pre = partition_rows(txn, &self.partition_layout, source_pre)?;
			let post = partition_rows(txn, &self.partition_layout, source_post)?;
			resolve_partitions_flow(
				txn,
				ObjectId::from(self.storage),
				&post.distinct,
				&mut self.verified_partitions,
			)?;
			Some((pre.rows, post.rows))
		} else {
			None
		};
		let mut keys: Vec<(EncodedKey, EncodedKey)> = Vec::with_capacity(row_count);
		for row_idx in 0..row_count {
			let (pre_row_number, post_row_number) = (pre_row_numbers[row_idx], post_row_numbers[row_idx]);
			let (pre_partition, post_partition) = match &partitions {
				Some((pre, post)) => (Some(pre[row_idx].clone()), Some(post[row_idx].clone())),
				None => (None, None),
			};
			keys.push((
				self.row_address(pre_partition, pre_row_number).encoded(pre_runs.next()),
				self.row_address(post_partition, post_row_number).encoded(post_runs.next()),
			));
		}

		let mut reads: Vec<(EncodedKey, Option<EncodedKey>)> = Vec::new();
		let mut read_slots: Vec<Option<usize>> = Vec::with_capacity(row_count);
		for (row_idx, (pre_key, post_key)) in keys.iter().enumerate() {
			if cached_created_at(&self.created_at, post_row_numbers[row_idx]).is_some() {
				read_slots.push(None);
				continue;
			}
			read_slots.push(Some(reads.len()));
			let pre = (pre_key.as_slice() != post_key.as_slice()).then(|| pre_key.clone());
			reads.push((post_key.clone(), pre));
		}
		let stored = stored_created_at(txn, &reads)?;

		let mut created: Vec<DateTime> = Vec::with_capacity(row_count);
		let mut present: Vec<bool> = Vec::with_capacity(row_count);
		for row_idx in 0..row_count {
			let post_row_number = post_row_numbers[row_idx];
			let prior = match cached_created_at(&self.created_at, post_row_number) {
				Some(cached) => Some(cached),
				None => {
					let Some(slot) = read_slots[row_idx] else {
						return internal_err!(
							"view row {} lost its cached created_at without a stored read",
							post_row_number.0
						);
					};
					stored[slot]
				}
			};
			present.push(prior.is_some());
			let Some(stamp) = prior.or_else(|| rows_post.datetime(row_idx, SystemColumn::CreatedAt)) else {
				return Err(ValueError::from(FlowSinkError::MissingSystemColumn {
					column: "created_at",
					row_idx,
				}));
			};
			remember_created_at(&mut self.created_at, post_row_number, stamp);
			created.push(stamp);
		}
		for (pre_row_number, post_row_number) in pre_row_numbers.iter().zip(&post_row_numbers) {
			if pre_row_number != post_row_number {
				self.created_at.remove(pre_row_number);
			}
		}

		let encoded = encode_rows(&self.shape, self.view.columns(), source_post, &rows_post, Some(&created))?;
		if self.tracks_rows {
			let post_partitions = partitions.as_ref().map(|(_, post)| post);
			for (row_idx, ((pre_key, post_key), row)) in keys.iter().zip(&encoded).enumerate() {
				let partition = post_partitions.map(|rows| rows[row_idx].clone());
				let previous = (present[row_idx] && pre_key == post_key)
					.then(|| rows_pre.datetime(row_idx, SystemColumn::Time))
					.flatten();
				writes.changes.push(RowWrite::of(
					partition,
					post_row_numbers[row_idx],
					post_key.clone(),
					row,
					previous,
				));
			}
		}
		FlowTableWriter::new(txn).update(keys
			.into_iter()
			.zip(encoded)
			.map(|((pre, post), row)| (pre, post, row))
			.collect())?;

		let (view, known_ids) = (&self.view, &mut self.known_ids);
		txn.emit(view.id(), rows_post.len(), |txn| {
			let ids_pre = dictionary_lookup_view_columns(txn, view.columns(), &rows_pre.values, known_ids)?;
			let mut rows_pre = rows_pre.with_values(ids_pre);
			let mut rows_post = rows_post.with_values(dict_post);
			rows_pre.set_created_at(&created);
			rows_post.set_created_at(&created);
			let emit = view_layout(view)?;
			Ok(Diff::update(
				rows_pre.emitted(view.columns(), &emit),
				rows_post.emitted(view.columns(), &emit),
			))
		})
	}
}

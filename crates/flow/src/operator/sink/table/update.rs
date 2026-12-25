// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
use reifydb_model::{
	interface::{
		catalog::{column::view_layout, object::ObjectId},
		change::Diff,
	},
	key::row::keys::RowKeys,
};
use reifydb_value::{error::ValueError, value::system_columns::SystemColumn};
use tracing::instrument;

use crate::{
	operator::sink::{
		RowWrite, RowWrites,
		encode::encode_rows,
		partition::{partition_rows, resolve_partitions_flow},
		sink_rows, stored_presence,
		table::{
			TableSink,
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
		let partitioned_pre = if self.is_partitioned() {
			dictionary_lookup_partition_columns(
				txn,
				self.view.columns(),
				self.partition_layout.indices(),
				&rows_pre,
			)?
		} else {
			rows_pre.clone()
		};
		let stored_post = dictionary_encode_view_columns(txn, self.view.columns(), &rows_post)?;
		let row_count = stored_post.len();
		let (pre_row_numbers, post_row_numbers) = (rows_pre.row_numbers()?, rows_post.row_numbers()?);
		let mut pre_runs = value_sort_runs(txn, &self.sort, self.view.columns(), &rows_pre)?.into_iter();
		let mut post_runs = value_sort_runs(txn, &self.sort, self.view.columns(), &rows_post)?.into_iter();
		let partitions = if self.is_partitioned() {
			let pre = partition_rows(txn, &self.partition_layout, &partitioned_pre)?;
			let post = partition_rows(txn, &self.partition_layout, &stored_post)?;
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
		let row_keys = RowKeys::new(self.storage);
		for row_idx in 0..row_count {
			let (pre_row_number, post_row_number) = (pre_row_numbers[row_idx], post_row_numbers[row_idx]);
			let (pre_partition, post_partition) = match &partitions {
				Some((pre, post)) => (Some(&pre[row_idx]), Some(&post[row_idx])),
				None => (None, None),
			};
			keys.push((
				row_keys.key(pre_partition, pre_runs.next().as_ref(), pre_row_number),
				row_keys.key(post_partition, post_runs.next().as_ref(), post_row_number),
			));
		}

		let present = if self.tracks_rows {
			let reads: Vec<(EncodedKey, Option<EncodedKey>)> = keys
				.iter()
				.map(|(pre_key, post_key)| {
					(
						post_key.clone(),
						(pre_key.as_slice() != post_key.as_slice()).then(|| pre_key.clone()),
					)
				})
				.collect();
			stored_presence(txn, &reads)?
		} else {
			Vec::new()
		};

		let encoded = encode_rows(&self.shape, self.view.columns(), &stored_post)?;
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

		let view = &self.view;
		txn.emit(view.id(), rows_post.len(), |txn| {
			let stored_pre = dictionary_lookup_view_columns(txn, view.columns(), &rows_pre)?;
			let emit = view_layout(view)?;
			Ok(Diff::update(
				stored_pre.emitted(view.columns(), &emit),
				stored_post.emitted(view.columns(), &emit),
			))
		})
	}
}

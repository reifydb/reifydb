// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, shape::RowShape, view::Row},
};
use reifydb_core::interface::{
	catalog::{column::view_layout, storage::StorageId, view::View},
	change::Diff,
};
use reifydb_flow::{
	operator::sink::{
		RowWrite, RowWrites, encode_rows,
		partition::{partition_rows, resolve_partitions_flow},
		sink_rows, stored_created_at,
		table::dictionary::{
			dictionary_encode_view_columns, dictionary_lookup_partition_columns,
			dictionary_lookup_view_columns,
		},
	},
	txn::Emit,
	writer::series::FlowSeriesWriter,
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, system_columns::SystemColumn},
};
use tracing::instrument;

use crate::{operator::sink::series_view::SinkSeriesViewOperator, transaction::deferred::DeferredTransaction};

impl SinkSeriesViewOperator {
	#[inline]
	#[instrument(name = "flow::operator::sink::series::update", level = "trace", skip_all, fields(rows = post.len()))]
	pub(crate) fn apply_series_view_update(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		shape: &RowShape,
		object_id: StorageId,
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
			&self.view.fully_qualified_name(),
			layout,
			pre,
			view.columns(),
			&self.runtime_context,
		)?;
		let rows_post = sink_rows(
			&mut self.plan,
			&self.view.fully_qualified_name(),
			layout,
			post,
			view.columns(),
			&self.runtime_context,
		)?;
		let dict_pre = if self.is_partitioned() {
			dictionary_lookup_partition_columns(
				txn,
				view.columns(),
				self.partition_layout.indices(),
				&rows_pre.values,
				&mut self.known_ids,
			)?
		} else {
			None
		};
		let dict_post =
			dictionary_encode_view_columns(txn, view.columns(), &rows_post.values, &mut self.known_ids)?;
		let source_pre = dict_pre.as_deref().unwrap_or(&rows_pre.values);
		let source_post = dict_post.as_deref().unwrap_or(&rows_post.values);
		let row_count = source_post.len();
		let mut pre_keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let mut post_keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let pre_row_numbers = rows_pre.row_numbers()?;
		let post_row_numbers = rows_post.row_numbers()?;
		let pre_series_keys = self.series_keys(view, layout, &rows_pre);
		let post_series_keys = self.series_keys(view, layout, &rows_post);
		let pre_series_keys = self.checked_series_keys(&pre_series_keys)?;
		let post_series_keys = self.checked_series_keys(&post_series_keys)?;
		let partitions = if self.is_partitioned() {
			let pre = partition_rows(txn, &self.partition_layout, source_pre)?;
			let post = partition_rows(txn, &self.partition_layout, source_post)?;
			resolve_partitions_flow(txn, object_id.into(), &post.distinct, &mut self.verified_partitions)?;
			Some((pre.rows, post.rows))
		} else {
			None
		};
		for row_idx in 0..row_count {
			let pre_row_number = pre_row_numbers[row_idx];
			let post_row_number = post_row_numbers[row_idx];

			let pre_series_key = pre_series_keys[row_idx];
			let post_series_key = post_series_keys[row_idx];

			let (pre_partition, post_partition) = match &partitions {
				Some((pre, post)) => (Some(pre[row_idx].clone()), Some(post[row_idx].clone())),
				None => (None, None),
			};
			let pre_key = self.row_address(pre_partition, pre_series_key, pre_row_number.0).encoded();
			let post_key = self.row_address(post_partition, post_series_key, post_row_number.0).encoded();
			pre_keys.push(pre_key);
			post_keys.push(post_key);
		}
		let reads: Vec<(EncodedKey, Option<EncodedKey>)> = pre_keys
			.iter()
			.zip(&post_keys)
			.map(|(pre_key, post_key)| (post_key.clone(), (pre_key != post_key).then(|| pre_key.clone())))
			.collect();
		let stored = stored_created_at(txn, &reads)?;
		let present: Vec<bool> = stored.iter().map(Option::is_some).collect();
		let mut created: Vec<DateTime> = Vec::with_capacity(rows_post.len());
		for (row_idx, stored) in stored.into_iter().enumerate() {
			match stored.or_else(|| rows_post.datetime(row_idx, SystemColumn::CreatedAt)) {
				Some(at) => created.push(at),
				None => break,
			}
		}
		let encoded = encode_rows(shape, view.columns(), source_post, &rows_post, Some(&created))?;
		if self.row_ttl.is_some() {
			let post_partitions = partitions.as_ref().map(|(_, post)| post);
			for (row_idx, (post_key, row)) in post_keys.iter().zip(&encoded).enumerate() {
				let partition = post_partitions.map(|rows| rows[row_idx].clone());
				let previous = (present[row_idx] && pre_keys[row_idx] == *post_key)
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
		FlowSeriesWriter::new(txn).update(pre_keys, post_keys, encoded)?;
		let known_ids = &mut self.known_ids;
		txn.emit(view.id(), rows_post.len(), |txn| {
			let ids_pre = dictionary_lookup_view_columns(txn, view.columns(), &rows_pre.values, known_ids)?;
			let rows_pre = rows_pre.with_values(ids_pre);
			let rows_post = rows_post.with_values(dict_post);
			let emit = view_layout(view)?;
			Ok(Diff::update(
				rows_pre.emitted(view.columns(), &emit),
				rows_post.emitted(view.columns(), &emit),
			))
		})?;
		Ok(())
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, layout::RowLayout, view::Row},
};
use reifydb_model::{
	interface::{catalog::column::view_layout, change::Diff},
	key::row::keys::RowKeys,
};
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{
	operator::sink::{
		RowWrite, RowWrites,
		encode::encode_rows,
		sink_rows,
		table::{
			TableSink,
			dictionary::{dictionary_encode_view_columns, value_sort_runs},
		},
	},
	txn::{Emit, FlowStorageTransaction, Intern},
	writer::table::FlowTableWriter,
};

impl TableSink {
	#[inline]
	#[instrument(name = "flow::operator::sink::view::insert", level = "debug", skip_all, fields(rows = post.len()))]
	pub(crate) fn apply_insert<T: FlowStorageTransaction + Emit + Intern>(
		&mut self,
		txn: &mut T,
		layout: &RowLayout,
		post: &[Row],
		writes: &mut RowWrites,
	) -> Result<(), ValueError> {
		if post.is_empty() {
			return Ok(());
		}
		let rows = sink_rows(
			&mut self.plan,
			&self.object,
			layout,
			post,
			self.view.columns(),
			&self.runtime_context,
		)?;
		let stored = dictionary_encode_view_columns(txn, self.view.columns(), &rows)?;
		let row_count = stored.len();
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let mut encoded_bytes_list: Vec<EncodedBytes> = Vec::with_capacity(row_count);
		let row_numbers = rows.row_numbers()?;
		let mut runs = value_sort_runs(txn, &self.sort, self.view.columns(), &rows)?.into_iter();
		let encoded = encode_rows(&self.shape, self.view.columns(), &stored)?;
		let partitions = self.resolved_partitions(txn, &stored)?;
		let row_keys = RowKeys::new(self.storage);
		if self.tracks_rows {
			writes.changes.reserve(row_count);
		}

		for ((row_idx, &row_number), encoded) in row_numbers.iter().enumerate().take(row_count).zip(encoded) {
			let partition = partitions.as_ref().map(|rows| &rows[row_idx]);
			let key = row_keys.key(partition, runs.next().as_ref(), row_number);
			if self.tracks_rows {
				writes.changes.push(RowWrite::of(
					partition.cloned(),
					row_number,
					key.clone(),
					&encoded,
					None,
				));
			}
			keys.push(key);
			encoded_bytes_list.push(encoded);
		}

		FlowTableWriter::new(txn).insert(keys, encoded_bytes_list)?;

		let view = &self.view;
		txn.emit(view.id(), stored.len(), |_| {
			Ok(Diff::insert(stored.emitted(view.columns(), &view_layout(view)?)))
		})
	}
}

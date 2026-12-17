// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		bytes::{EncodedBytes, read_created_at},
		layout::RowLayout,
		view::Row,
	},
};
use reifydb_core::interface::{catalog::column::view_layout, change::Diff};
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{
	operator::sink::{
		RowWrite, RowWrites, encode_rows, sink_rows,
		table::{
			TableSink,
			created_at::remember_created_at,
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
		let dict_encoded =
			dictionary_encode_view_columns(txn, self.view.columns(), &rows.values, &mut self.known_ids)?;
		let source = dict_encoded.as_deref().unwrap_or(&rows.values);
		let row_count = source.len();
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let mut encoded_bytes_list: Vec<EncodedBytes> = Vec::with_capacity(row_count);
		let row_numbers = rows.row_numbers()?;
		let mut runs = value_sort_runs(txn, &self.sort, self.view.columns(), &rows.values)?.into_iter();
		let encoded = encode_rows(&self.shape, self.view.columns(), source, &rows, None)?;
		let partitions = self.resolved_partitions(txn, source)?;

		for ((row_idx, &row_number), encoded) in row_numbers.iter().enumerate().take(row_count).zip(encoded) {
			let partition = partitions.as_ref().map(|rows| rows[row_idx].clone());
			let key = self.row_address(partition.clone(), row_number).encoded(runs.next());
			if self.tracks_rows {
				writes.changes.push(RowWrite::of(partition, row_number, key.clone(), &encoded, None));
			}
			remember_created_at(&mut self.created_at, row_number, read_created_at(&encoded));
			keys.push(key);
			encoded_bytes_list.push(encoded);
		}

		FlowTableWriter::new(txn).insert(keys, encoded_bytes_list)?;

		let rows = rows.with_values(dict_encoded);
		let view = &self.view;
		txn.emit(view.id(), rows.len(), |_| Ok(Diff::insert(rows.emitted(view.columns(), &view_layout(view)?))))
	}
}

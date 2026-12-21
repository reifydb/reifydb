// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, layout::RowLayout, shape::registered::RegisteredRowShape, view::Row},
};
use reifydb_core::interface::{
	catalog::{column::view_layout, storage::StorageId, view::View},
	change::Diff,
};
use reifydb_flow::{
	operator::sink::{
		RowWrite, RowWrites, encode_rows, sink_rows, table::dictionary::dictionary_encode_view_columns,
	},
	txn::Emit,
	writer::series::FlowSeriesWriter,
};
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{operator::sink::series_view::SinkSeriesViewOperator, transaction::deferred::DeferredTransaction};

impl SinkSeriesViewOperator {
	#[inline]
	#[instrument(name = "flow::operator::sink::series::insert", level = "trace", skip_all, fields(rows = post.len()))]
	pub(crate) fn apply_series_view_insert(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		shape: &RegisteredRowShape,
		object_id: StorageId,
		layout: &RowLayout,
		post: &[Row],
		writes: &mut RowWrites,
	) -> Result<(), ValueError> {
		if post.is_empty() {
			return Ok(());
		}
		let rows = sink_rows(
			&mut self.plan,
			&self.view.fully_qualified_name(),
			layout,
			post,
			view.columns(),
			&self.runtime_context,
		)?;
		let dict_encoded =
			dictionary_encode_view_columns(txn, view.columns(), &rows.values, &mut self.known_ids)?;
		let source = dict_encoded.as_deref().unwrap_or(&rows.values);
		let row_count = source.len();
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let mut encoded_bytes_list: Vec<EncodedBytes> = Vec::with_capacity(row_count);
		let row_numbers = rows.row_numbers()?;
		let series_keys = self.series_keys(view, layout, &rows);
		let encoded = encode_rows(shape, view.columns(), source, &rows)?;
		let series_keys = self.checked_series_keys(&series_keys)?;
		let partitions = self.resolved_partitions(txn, object_id, source)?;
		for ((row_idx, &row_number), encoded) in row_numbers.iter().enumerate().take(row_count).zip(encoded) {
			let partition = partitions.as_ref().map(|rows| rows[row_idx].clone());
			let key = self.row_address(partition.clone(), series_keys[row_idx], row_number.0).encoded();
			if self.row_ttl.is_some() {
				writes.changes.push(RowWrite::of(partition, row_number, key.clone(), &encoded, None));
			}
			keys.push(key);
			encoded_bytes_list.push(encoded);
		}
		FlowSeriesWriter::new(txn).append(keys, encoded_bytes_list)?;
		let rows = rows.with_values(dict_encoded);
		txn.emit(view.id(), rows.len(), |_| {
			Ok(Diff::insert(rows.emitted(view.columns(), &view_layout(view)?)))
		})?;
		Ok(())
	}
}

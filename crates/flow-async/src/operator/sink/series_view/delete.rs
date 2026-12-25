// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
use reifydb_flow::{
	operator::sink::{partition::partition_rows, sink_rows, table::dictionary::dictionary_lookup_view_columns},
	txn::Emit,
	writer::series::FlowSeriesWriter,
};
use reifydb_model::interface::{
	catalog::{column::view_layout, view::View},
	change::Diff,
};
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{operator::sink::series_view::SinkSeriesViewOperator, transaction::deferred::DeferredTransaction};

impl SinkSeriesViewOperator {
	#[inline]
	#[instrument(name = "flow::operator::sink::series::remove", level = "trace", skip_all, fields(rows = pre.len()))]
	pub(crate) fn apply_series_view_remove(
		&mut self,
		txn: &mut DeferredTransaction,
		view: &View,
		layout: &RowLayout,
		pre: &[Row],
	) -> Result<(), ValueError> {
		if pre.is_empty() {
			return Ok(());
		}
		let rows = sink_rows(
			&mut self.plan,
			&self.view.fully_qualified_name(),
			layout,
			pre,
			view.columns(),
			&self.runtime_context,
		)?;
		let stored = dictionary_lookup_view_columns(txn, view.columns(), &rows)?;
		let row_count = rows.len();
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let row_numbers = rows.row_numbers()?;
		let series_keys = self.series_keys(view, layout, &rows);
		let partitions = if self.is_partitioned() {
			Some(partition_rows(txn, &self.partition_layout, &stored)?.rows)
		} else {
			None
		};
		for (row_idx, &row_number) in row_numbers.iter().enumerate().take(row_count) {
			let series_key = self.series_key_at(&series_keys, row_idx)?;
			let partition = partitions.as_ref().map(|rows| rows[row_idx].clone());
			let key = self.row_address(partition, series_key, row_number.0).encoded();
			keys.push(key);
		}
		FlowSeriesWriter::new(txn).delete(keys)?;
		txn.emit(view.id(), stored.len(), |_| {
			Ok(Diff::remove(stored.emitted(view.columns(), &view_layout(view)?)))
		})?;
		Ok(())
	}
}

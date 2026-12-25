// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
use reifydb_model::{
	interface::{catalog::column::view_layout, change::Diff},
	key::row::keys::RowKeys,
};
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{
	operator::sink::{
		partition::partition_rows,
		sink_rows,
		table::{
			TableSink,
			dictionary::{dictionary_lookup_view_columns, value_sort_runs},
		},
	},
	txn::{Emit, FlowStorageTransaction, Intern},
	writer::table::FlowTableWriter,
};

impl TableSink {
	#[inline]
	#[instrument(name = "flow::operator::sink::view::remove", level = "trace", skip_all, fields(rows = pre.len()))]
	pub(crate) fn apply_remove<T: FlowStorageTransaction + Emit + Intern>(
		&mut self,
		txn: &mut T,
		layout: &RowLayout,
		pre: &[Row],
	) -> Result<(), ValueError> {
		if pre.is_empty() {
			return Ok(());
		}
		let rows = sink_rows(
			&mut self.plan,
			&self.object,
			layout,
			pre,
			self.view.columns(),
			&self.runtime_context,
		)?;
		let stored = dictionary_lookup_view_columns(txn, self.view.columns(), &rows)?;
		let row_count = stored.len();
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let row_numbers = rows.row_numbers()?;
		let mut runs = value_sort_runs(txn, &self.sort, self.view.columns(), &rows)?.into_iter();
		let partitions = if self.is_partitioned() {
			Some(partition_rows(txn, &self.partition_layout, &stored)?.rows)
		} else {
			None
		};
		let row_keys = RowKeys::new(self.storage);
		for (row_idx, &row_number) in row_numbers.iter().enumerate().take(row_count) {
			let partition = partitions.as_ref().map(|rows| &rows[row_idx]);
			keys.push(row_keys.key(partition, runs.next().as_ref(), row_number));
		}

		FlowTableWriter::new(txn).delete(keys)?;

		let view = &self.view;
		txn.emit(view.id(), stored.len(), |_| {
			Ok(Diff::remove(stored.emitted(view.columns(), &view_layout(view)?)))
		})
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
use reifydb_core::interface::{catalog::column::view_layout, change::Diff};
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
		let dict_encoded =
			dictionary_lookup_view_columns(txn, self.view.columns(), &rows.values, &mut self.known_ids)?;
		let source = dict_encoded.as_deref().unwrap_or(&rows.values);
		let row_count = source.len();
		let mut keys: Vec<EncodedKey> = Vec::with_capacity(row_count);
		let row_numbers = rows.row_numbers()?;
		let mut runs = value_sort_runs(txn, &self.sort, self.view.columns(), &rows.values)?.into_iter();
		let partitions = if self.is_partitioned() {
			Some(partition_rows(txn, &self.partition_layout, source)?.rows)
		} else {
			None
		};
		for (row_idx, &row_number) in row_numbers.iter().enumerate().take(row_count) {
			let partition = partitions.as_ref().map(|rows| rows[row_idx].clone());
			keys.push(self.row_address(partition, row_number).encoded(runs.next()));
		}

		FlowTableWriter::new(txn).delete(keys)?;

		let rows = rows.with_values(dict_encoded);
		let view = &self.view;
		txn.emit(view.id(), rows.len(), |_| Ok(Diff::remove(rows.emitted(view.columns(), &view_layout(view)?))))
	}
}

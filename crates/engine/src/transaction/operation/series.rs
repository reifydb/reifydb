// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::{EncodedBytes, RowBuilder},
	series::EncodedSeriesRowBuilder,
	shape::RowShape,
	view::Row,
};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::{object::ObjectId, series::Series},
		change::{Change, ChangeOrigin, Diff},
	},
	key::any::TaggedKey,
	partition::{PartitionError, partitions_of_rows},
};
use reifydb_flow::writer::series::SeriesWriter;
use reifydb_transaction::{
	interceptor::{WithInterceptors, series_row::SeriesRowInterceptor},
	transaction::Transaction,
};
use reifydb_value::{
	error::ValueError,
	value::{Value, partition::Partition, row_number::RowNumber},
};
use smallvec::smallvec;

use crate::{error::EngineError, transaction::operation::storage::DmlTransaction};

pub(crate) struct SeriesRows<'a> {
	pub keys: Vec<TaggedKey>,
	pub partitions: &'a [Partition],
	pub rows: Vec<EncodedSeriesRowBuilder>,
}

impl SeriesRows<'_> {
	fn run_pre_insert(
		&mut self,
		transaction: &mut Transaction<'_>,
		series: &Series,
		shape: &RowShape,
	) -> Result<(), ValueError> {
		let hooks = transaction.series_row_pre_insert_interceptors();
		if hooks.is_empty() {
			return Ok(());
		}
		let key_cells = series_key_cells(shape, &self.rows);
		SeriesRowInterceptor::pre_insert(transaction, series, &mut self.rows)?;
		self.refuse_moved_partitions(series, shape)?;
		let hooked_cells = series_key_cells(shape, &self.rows);
		refuse_changed_keys(series, &key_cells, &hooked_cells)
	}

	fn refuse_moved_partitions(&self, series: &Series, shape: &RowShape) -> Result<(), ValueError> {
		let written: Vec<EncodedBytes> = self.rows.iter().map(|row| row.clone().freeze_bytes()).collect();
		if moved_series_partitions(series, shape, self.partitions, &written)? {
			return Err(PartitionError::PartitionColumnChangedByHook {
				object: ObjectId::series(series.id),
			}
			.into());
		}
		Ok(())
	}
}

pub(crate) fn write_series_rows(
	txn: &mut Transaction<'_>,
	series: &Series,
	shape: &RowShape,
	mut write: SeriesRows<'_>,
) -> Result<Vec<EncodedBytes>, ValueError> {
	assert_eq!(write.keys.len(), write.rows.len(), "keys/rows length mismatch");
	assert!(
		if series.partition_by.is_empty() {
			write.partitions.is_empty()
		} else {
			write.partitions.len() == write.rows.len()
		},
		"a partitioned series needs one partition per row, an unpartitioned series none"
	);
	if write.rows.is_empty() {
		return Ok(Vec::new());
	}

	write.run_pre_insert(txn, series, shape)?;

	let written: Vec<EncodedBytes> = write.rows.into_iter().map(|row| row.freeze_bytes()).collect();
	let written = SeriesWriter::new(&mut DmlTransaction::over(txn.reborrow()))
		.append(write.keys.into_iter().zip(written).collect())?
		.written;
	if !txn.series_row_post_insert_interceptors().is_empty() {
		SeriesRowInterceptor::post_insert(txn, series, &written)?;
	}
	Ok(written)
}

fn series_key_cells(shape: &RowShape, rows: &[EncodedSeriesRowBuilder]) -> Vec<Value> {
	rows.iter().map(|row| shape.get_value(row, 0)).collect()
}

fn refuse_changed_keys(series: &Series, key_cells: &[Value], hooked_cells: &[Value]) -> Result<(), ValueError> {
	if hooked_cells != key_cells {
		return Err(EngineError::SeriesKeyChangedByHook {
			series: series.name.clone(),
			column: series.key.column().to_string(),
		}
		.into());
	}
	Ok(())
}

fn series_partition_indices(series: &Series) -> Vec<usize> {
	let key_column = series.key.column();
	series.partition_by
		.iter()
		.map(|name| {
			if name == key_column {
				0
			} else {
				1 + series
					.data_columns()
					.position(|c| c.name == *name)
					.expect("partition column must exist (validated during planning)")
			}
		})
		.collect()
}

pub(crate) fn moved_series_partitions(
	series: &Series,
	shape: &RowShape,
	partitions: &[Partition],
	rows: &[EncodedBytes],
) -> Result<bool, ValueError> {
	if series.partition_by.is_empty() {
		return Ok(false);
	}
	Ok(partitions_of_rows(shape, &series_partition_indices(series), rows)? != partitions)
}

pub(crate) fn emit_series_remove_change(txn: &mut Transaction<'_>, series: &Series, pre: Vec<Row>) {
	let changed_at = txn.context().statement.time;
	txn.track_flow_change(Change {
		origin: ChangeOrigin::Object(ObjectId::series(series.id)),
		version: ChangeVersion::from(CommitVersion(0)),
		diffs: smallvec![Diff::remove(pre)],
		changed_at,
	});
}

pub(crate) fn remove_series_rows(
	txn: &mut Transaction<'_>,
	series: &Series,
	ids: &[RowNumber],
	removals: Vec<(TaggedKey, EncodedBytes)>,
) -> Result<(), ValueError> {
	assert_eq!(ids.len(), removals.len(), "ids/removals length mismatch");
	if ids.is_empty() {
		return Ok(());
	}
	if !txn.series_row_pre_delete_interceptors().is_empty() {
		SeriesRowInterceptor::pre_delete(txn, series, ids)?;
	}
	let replaced = SeriesWriter::new(&mut DmlTransaction::over(txn.reborrow())).delete(removals)?.replaced;
	if !txn.series_row_post_delete_interceptors().is_empty() {
		SeriesRowInterceptor::post_delete(txn, series, &replaced)?;
	}
	Ok(())
}

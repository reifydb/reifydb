// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_codec::row::{
	bytes::EncodedBytes,
	shape::{RowShape, fingerprint::RowShapeFingerprint},
	table::EncodedTableRow,
};
use reifydb_core::{
	error::diagnostic,
	interface::store::MultiVersionRow,
	key::row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
	value::{batch::encoded::append_rows_fitted, column::builder::ColumnBuilder},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error, error::ValueError, value::row_number::RowNumber};
use tracing::instrument;

use crate::vm::volcano::scan::table::{ScannedBatch, TableScanNode};

impl TableScanNode {
	fn get_or_load_shape<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		fingerprint: RowShapeFingerprint,
	) -> Result<RowShape, ValueError> {
		if let Some(shape) = &self.shape
			&& shape.fingerprint() == fingerprint
		{
			return Ok(shape.clone());
		}

		let stored_ctx = self.context.as_ref().expect("TableScanNode context not set");
		let shape = stored_ctx.services.catalog.get_or_load_row_shape(fingerprint, rx)?.ok_or_else(|| {
			error!(diagnostic::internal::internal(format!(
				"RowShape with fingerprint {:?} not found for table {}",
				fingerprint,
				self.table.def().name
			)))
		})?;

		self.shape = Some(shape.clone());

		Ok(shape)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::table::drain_partitioned")]
	pub(crate) fn drain_batch_partitioned(
		stream: &mut dyn Iterator<Item = Result<MultiVersionRow<StoragePartitionedRowKey>, ValueError>>,
		batch_size: u64,
	) -> Result<(ScannedBatch, Option<StoragePartitionedRowKey>), ValueError> {
		let mut batch = ScannedBatch::default();
		let mut last = None;

		for _ in 0..batch_size {
			match stream.next() {
				Some(Ok(multi)) => {
					batch.rows.push(multi.bytes);
					batch.row_numbers.push(multi.key.row());
					batch.partitions.push(multi.key.partition());
					batch.commit_versions.push(multi.version.0);
					last = Some(multi.key);
				}
				Some(Err(e)) => return Err(e),
				None => {
					batch.exhausted = true;
					break;
				}
			}
		}

		Ok((batch, last))
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::table::drain_row")]
	pub(crate) fn drain_batch_row(
		stream: &mut dyn Iterator<Item = Result<MultiVersionRow<StorageRowKey>, ValueError>>,
		batch_size: u64,
	) -> Result<(ScannedBatch, Option<StorageRowKey>), ValueError> {
		let mut batch = ScannedBatch::default();
		let mut last = None;

		for _ in 0..batch_size {
			match stream.next() {
				Some(Ok(multi)) => {
					batch.rows.push(multi.bytes);
					batch.row_numbers.push(multi.key.row());
					batch.commit_versions.push(multi.version.0);
					last = Some(multi.key);
				}
				Some(Err(e)) => return Err(e),
				None => {
					batch.exhausted = true;
					break;
				}
			}
		}

		Ok((batch, last))
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::table::column_alloc")]
	pub(crate) fn storage_columns(&self) -> Vec<(FieldRef, ArrayRef)> {
		self.table
			.columns()
			.iter()
			.enumerate()
			.map(|(idx, col)| {
				ColumnBuilder::with_capacity(self.storage_types[idx].clone(), 0).finish(&col.name)
			})
			.collect()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::table::empty_columns")]
	pub(crate) fn empty_columns(&self) -> Vec<(FieldRef, ArrayRef)> {
		self.table
			.columns()
			.iter()
			.map(|col| ColumnBuilder::with_capacity(col.constraint.get_type(), 0).finish(&col.name))
			.collect()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::table::append_rows")]
	pub(crate) fn append_batch<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		columns: RecordBatch,
		bytes_vec: Vec<EncodedBytes>,
		row_numbers: Vec<RowNumber>,
	) -> Result<RecordBatch, ValueError> {
		let mut columns = columns;
		let mut rows = bytes_vec.into_iter().peekable();
		let mut numbers = row_numbers.into_iter();
		while let Some(first) = rows.next() {
			let fingerprint = EncodedTableRow::view(&first).fingerprint();
			let mut run = vec![first];
			while let Some(next) =
				rows.next_if(|row| EncodedTableRow::view(row).fingerprint() == fingerprint)
			{
				run.push(next);
			}
			let run_numbers: Vec<RowNumber> = numbers.by_ref().take(run.len()).collect();
			let shape = self.get_or_load_shape(rx, fingerprint)?;
			columns = append_rows_fitted(columns, &shape, run, run_numbers)?;
		}
		Ok(columns)
	}
}

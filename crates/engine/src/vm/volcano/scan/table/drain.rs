// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::key::row::{StorageRowKey, partitioned::StoragePartitionedRowKey};
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::vm::volcano::scan::table::{ScannedBatch, TableScanNode};

impl TableScanNode {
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
}

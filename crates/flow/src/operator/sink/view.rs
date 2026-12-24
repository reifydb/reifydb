// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	interface::catalog::storage::StorageId,
	key::{
		row::{
			RowKey,
			partitioned::PartitionedRowKey,
			sorted::{PartitionedSortedViewRowKey, SortedViewRowKey},
		},
		sort_run::SortRun,
	},
};
use reifydb_value::value::{partition::Partition, row_number::RowNumber};

#[inline]
pub fn row_key(storage: StorageId, row: RowNumber) -> EncodedKey {
	RowKey::encoded(storage, row)
}

#[inline]
pub fn sorted_view_key(storage: StorageId, run: Option<SortRun>, row: RowNumber) -> EncodedKey {
	match run {
		Some(run) => SortedViewRowKey::encoded(storage, run, row),
		None => row_key(storage, row),
	}
}

#[inline]
pub fn partitioned_key(storage: StorageId, run: Option<SortRun>, partition: Partition, row: RowNumber) -> EncodedKey {
	match run {
		Some(run) => PartitionedSortedViewRowKey::encoded(storage, partition, run, row),
		None => PartitionedRowKey::encoded(storage, partition, row),
	}
}

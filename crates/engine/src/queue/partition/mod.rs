// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{queue::EncodedQueueRow, shape::RowShape};
use reifydb_core::{interface::catalog::queue::Queue, partition, partition::QueuePlacement};
use reifydb_value::error::ValueError;
#[cfg(test)]
use reifydb_value::value::partition::Partition;

pub fn ordered_by_index(queue: &Queue) -> Result<Option<usize>, ValueError> {
	partition::ordered_by_index(queue)
}

pub fn partition_by_indices(queue: &Queue) -> Vec<usize> {
	partition::partition_by_indices(queue)
}

pub fn placement_of(
	shape: &RowShape,
	row: &EncodedQueueRow,
	partition_by: &[usize],
	ordered_by: Option<usize>,
) -> QueuePlacement {
	partition::placement_of(shape, row, partition_by, ordered_by)
}

#[cfg(test)]
mod tests;

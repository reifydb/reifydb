// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{datetime::DateTime, partition::Partition, row_number::RowNumber};

use crate::{
	key::typed::{
		BoundedKey, DenseKey, KeyLayout,
		direction::{Asc, Direction, KeyField},
		layout::{KeyColumn, KeyColumnType, KeyLayout, KeyValue, KeyValues},
	},
	metrics::heap::HeapSize,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct RowTtlEntryKey {
	pub due: Asc<DateTime>,
	pub first_row: Asc<RowNumber>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct PartitionedRowTtlEntryKey {
	pub partition: Asc<Partition>,
	pub due: Asc<DateTime>,
	pub first_row: Asc<RowNumber>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct RowTtlTimerKey {
	pub partition: Asc<Partition>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowTtlEntry;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartitionedRowTtlEntry;

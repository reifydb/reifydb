// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{datetime::DateTime, row_number::RowNumber};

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowTtlEntry;

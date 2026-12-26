// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{datetime::DateTime, partition::Partition, row_number::RowNumber};

use crate::key::sort_run::SortRun;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowAddress {
	Row,
	Series(u64),
	Sorted(SortRun),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockRow {
	pub row: RowNumber,
	pub due: DateTime,
	pub partition: Option<Partition>,
	pub address: RowAddress,
}

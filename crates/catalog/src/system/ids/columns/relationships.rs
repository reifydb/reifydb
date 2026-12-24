// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::column::ColumnId;

pub const ID: ColumnId = ColumnId(1);
pub const NAMESPACE_ID: ColumnId = ColumnId(2);
pub const NAME: ColumnId = ColumnId(3);
pub const SOURCE_TABLE_ID: ColumnId = ColumnId(4);
pub const SOURCE_COLUMN_ID: ColumnId = ColumnId(5);
pub const TARGET_TABLE_ID: ColumnId = ColumnId(6);
pub const TARGET_COLUMN_ID: ColumnId = ColumnId(7);
pub const JUNCTION_TABLE_ID: ColumnId = ColumnId(8);
pub const JUNCTION_SOURCE_COLUMN_ID: ColumnId = ColumnId(9);
pub const JUNCTION_TARGET_COLUMN_ID: ColumnId = ColumnId(10);
pub const CARDINALITY: ColumnId = ColumnId(11);

pub const ALL: [ColumnId; 11] = [
	ID,
	NAMESPACE_ID,
	NAME,
	SOURCE_TABLE_ID,
	SOURCE_COLUMN_ID,
	TARGET_TABLE_ID,
	TARGET_COLUMN_ID,
	JUNCTION_TABLE_ID,
	JUNCTION_SOURCE_COLUMN_ID,
	JUNCTION_TARGET_COLUMN_ID,
	CARDINALITY,
];

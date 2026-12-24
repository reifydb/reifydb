// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::column::ColumnId;

pub const ID: ColumnId = ColumnId(1);
pub const NAMESPACE_ID: ColumnId = ColumnId(2);
pub const NAME: ColumnId = ColumnId(3);
pub const PARTITION_BY: ColumnId = ColumnId(4);
pub const ORDERED_BY: ColumnId = ColumnId(5);
pub const DEDUPLICATE_BY: ColumnId = ColumnId(6);
pub const DEDUPLICATE_TTL: ColumnId = ColumnId(7);

pub const TIME_DOMAIN: ColumnId = ColumnId(8);
pub const TIME_COLUMN: ColumnId = ColumnId(9);

pub const DEPTH: ColumnId = ColumnId(10);
pub const IN_FLIGHT: ColumnId = ColumnId(11);
pub const BLOCKED_KEYS: ColumnId = ColumnId(12);
pub const DEAD: ColumnId = ColumnId(13);
pub const DONE: ColumnId = ColumnId(14);
pub const OLDEST_DUE_AT: ColumnId = ColumnId(15);

pub const ALL: [ColumnId; 15] = [
	ID,
	NAMESPACE_ID,
	NAME,
	PARTITION_BY,
	ORDERED_BY,
	DEDUPLICATE_BY,
	DEDUPLICATE_TTL,
	TIME_DOMAIN,
	TIME_COLUMN,
	DEPTH,
	IN_FLIGHT,
	BLOCKED_KEYS,
	DEAD,
	DONE,
	OLDEST_DUE_AT,
];

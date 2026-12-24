// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::column::ColumnId;

pub const ID: ColumnId = ColumnId(1);
pub const NAMESPACE_ID: ColumnId = ColumnId(2);
pub const NAME: ColumnId = ColumnId(3);
pub const TAG_ID: ColumnId = ColumnId(4);
pub const KEY_COLUMN: ColumnId = ColumnId(5);
pub const KEY_KIND: ColumnId = ColumnId(6);

pub const TIME_DOMAIN: ColumnId = ColumnId(7);
pub const TIME_COLUMN: ColumnId = ColumnId(8);
pub const DURABILITY: ColumnId = ColumnId(9);

pub const ALL: [ColumnId; 9] =
	[ID, NAMESPACE_ID, NAME, TAG_ID, KEY_COLUMN, KEY_KIND, TIME_DOMAIN, TIME_COLUMN, DURABILITY];

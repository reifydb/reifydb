// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::column::ColumnId;

pub const ID: ColumnId = ColumnId(1);
pub const NAMESPACE_ID: ColumnId = ColumnId(2);
pub const NAME: ColumnId = ColumnId(3);
pub const CAPACITY: ColumnId = ColumnId(4);
pub const PRIMARY_KEY_ID: ColumnId = ColumnId(5);

pub const TIME_DOMAIN: ColumnId = ColumnId(6);
pub const TIME_COLUMN: ColumnId = ColumnId(7);
pub const DURABILITY: ColumnId = ColumnId(8);

pub const ALL: [ColumnId; 8] = [ID, NAMESPACE_ID, NAME, CAPACITY, PRIMARY_KEY_ID, TIME_DOMAIN, TIME_COLUMN, DURABILITY];

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::column::ColumnId;

pub const ID: ColumnId = ColumnId(1);
pub const KIND: ColumnId = ColumnId(2);
pub const PERSISTED: ColumnId = ColumnId(3);
pub const NEXT: ColumnId = ColumnId(4);
pub const END: ColumnId = ColumnId(5);

pub const ALL: [ColumnId; 5] = [ID, KIND, PERSISTED, NEXT, END];

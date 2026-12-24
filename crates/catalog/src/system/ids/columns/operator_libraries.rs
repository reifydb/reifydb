// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::column::ColumnId;

pub const OPERATOR_NAME: ColumnId = ColumnId(1);
pub const LIBRARY_PATH: ColumnId = ColumnId(2);
pub const ABI: ColumnId = ColumnId(3);
pub const CAN_INSERT: ColumnId = ColumnId(4);
pub const CAN_UPDATE: ColumnId = ColumnId(5);
pub const CAN_DELETE: ColumnId = ColumnId(6);
pub const SHIM: ColumnId = ColumnId(7);

pub const ALL: [ColumnId; 7] = [OPERATOR_NAME, LIBRARY_PATH, ABI, SHIM, CAN_INSERT, CAN_UPDATE, CAN_DELETE];

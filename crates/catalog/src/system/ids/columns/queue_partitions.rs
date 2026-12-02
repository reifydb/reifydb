// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::id::column::ColumnId;

pub const QUEUE_ID: ColumnId = ColumnId(1);
pub const PARTITION: ColumnId = ColumnId(2);
pub const DEPTH: ColumnId = ColumnId(3);
pub const IN_FLIGHT: ColumnId = ColumnId(4);
pub const BLOCKED_KEYS: ColumnId = ColumnId(5);
pub const OLDEST_DUE_AT: ColumnId = ColumnId(6);

pub const ALL: [ColumnId; 6] = [QUEUE_ID, PARTITION, DEPTH, IN_FLIGHT, BLOCKED_KEYS, OLDEST_DUE_AT];

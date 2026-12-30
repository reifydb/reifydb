// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::column::ColumnId;

pub const ID: ColumnId = ColumnId(1);
pub const NAME: ColumnId = ColumnId(2);
pub const TARGET_TYPE: ColumnId = ColumnId(3);
pub const TARGET_NAMESPACE: ColumnId = ColumnId(4);
pub const TARGET_OBJECT: ColumnId = ColumnId(5);
pub const ENABLED: ColumnId = ColumnId(6);

pub const ALL: [ColumnId; 6] = [ID, NAME, TARGET_TYPE, TARGET_NAMESPACE, TARGET_OBJECT, ENABLED];

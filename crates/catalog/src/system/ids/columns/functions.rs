// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::column::ColumnId;

pub const NAME: ColumnId = ColumnId(1);
pub const NAMESPACE: ColumnId = ColumnId(2);
pub const KIND: ColumnId = ColumnId(3);
pub const ARGS_MIN: ColumnId = ColumnId(4);
pub const ARGS_MAX: ColumnId = ColumnId(5);
pub const DESCRIPTION: ColumnId = ColumnId(6);
pub const ALIAS_OF: ColumnId = ColumnId(7);

pub const ALL: [ColumnId; 7] = [NAME, NAMESPACE, KIND, ARGS_MIN, ARGS_MAX, DESCRIPTION, ALIAS_OF];

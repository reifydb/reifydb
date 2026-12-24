// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::column::ColumnId;

pub const ID: ColumnId = ColumnId(1);
pub const VARIANT_TAG: ColumnId = ColumnId(2);
pub const VARIANT_NAME: ColumnId = ColumnId(3);
pub const FIELD_COUNT: ColumnId = ColumnId(4);
pub const FIELD_INDEX: ColumnId = ColumnId(5);
pub const FIELD_NAME: ColumnId = ColumnId(6);
pub const FIELD_TYPE: ColumnId = ColumnId(7);

pub const ALL: [ColumnId; 7] = [ID, VARIANT_TAG, VARIANT_NAME, FIELD_COUNT, FIELD_INDEX, FIELD_NAME, FIELD_TYPE];

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_value::value::system_columns::SystemColumn;

pub(crate) static NO_COLUMNS: RowLayout = RowLayout::empty();

pub(crate) fn forwarded(name: &str, forward: &[SystemColumn]) -> bool {
	SystemColumn::from_name(name).is_some_and(|column| forward.contains(&column))
}

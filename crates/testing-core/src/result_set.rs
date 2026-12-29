// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{result_set::ResultSet, row::layout::RowLayout};
use reifydb_value::value::system_columns::SystemColumn;

pub trait ResultSetExt {
	fn clear_timestamps(&mut self);
}

impl ResultSetExt for ResultSet {
	fn clear_timestamps(&mut self) {
		let keep = [
			SystemColumn::RowNumbers,
			SystemColumn::Partitions,
			SystemColumn::Time,
			SystemColumn::CommitVersion,
		];
		let kept = self
			.layout
			.columns()
			.iter()
			.filter(|column| {
				SystemColumn::from_name(&column.name).is_none_or(|system| keep.contains(&system))
			})
			.cloned()
			.collect();
		self.layout = Arc::new(RowLayout::new(kept));
	}
}

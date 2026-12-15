// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::Iter;

use reifydb_codec::row::view::{Row, RowSlot};
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use crate::interface::consolidate::row_number_of;

pub(crate) struct RowNumbers<'rows> {
	rows: Iter<'rows, Row>,
	column: Option<(usize, RowSlot)>,
}

impl<'rows> RowNumbers<'rows> {
	pub(crate) fn new(rows: &'rows [Row], take: usize, column: Option<(usize, RowSlot)>) -> Self {
		RowNumbers {
			rows: rows[..take].iter(),
			column,
		}
	}
}

impl Iterator for RowNumbers<'_> {
	type Item = Result<RowNumber, ValueError>;

	fn next(&mut self) -> Option<Result<RowNumber, ValueError>> {
		let column = self.column;
		self.rows.find_map(|row| row_number_of(row, column).transpose())
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let (_, upper) = self.rows.size_hint();
		(0, upper)
	}
}

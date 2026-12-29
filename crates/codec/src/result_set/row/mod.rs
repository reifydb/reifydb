// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, rc::Rc};

use reifydb_value::value::{Value, try_from::TryFromValue};

use crate::{
	result_set::{ResultSet, extract::ResultSetError},
	row::view::{Row, RowSlot},
};

#[derive(Debug)]
pub struct ResultSetRow<'a> {
	slots: Rc<HashMap<&'a str, RowSlot>>,
	row: &'a Row,
	row_idx: usize,
}

impl<'a> ResultSetRow<'a> {
	pub fn get<T: TryFromValue>(&self, column: &str) -> Result<Option<T>, ResultSetError> {
		let slot = *self.slots.get(column).ok_or_else(|| ResultSetError::ColumnNotFound {
			name: column.to_string(),
		})?;

		match self.row.value(slot) {
			Value::None {
				..
			} => Ok(None),
			value => T::try_from_value(&value).map(Some).map_err(|e| ResultSetError::ValueError {
				column: column.to_string(),
				row: self.row_idx,
				error: e,
			}),
		}
	}
}

pub struct ResultSetRows<'a> {
	slots: Rc<HashMap<&'a str, RowSlot>>,
	rows: &'a [Row],
	current: usize,
	len: usize,
}

impl<'a> ResultSetRows<'a> {
	fn new(result_set: &'a ResultSet) -> Self {
		let slots =
			result_set.layout.columns().iter().map(|column| (column.name.as_str(), column.slot)).collect();
		Self {
			slots: Rc::new(slots),
			rows: &result_set.rows,
			current: 0,
			len: result_set.rows.len(),
		}
	}

	fn at(&self, row_idx: usize) -> ResultSetRow<'a> {
		ResultSetRow {
			slots: Rc::clone(&self.slots),
			row: &self.rows[row_idx],
			row_idx,
		}
	}
}

impl<'a> Iterator for ResultSetRows<'a> {
	type Item = ResultSetRow<'a>;

	fn next(&mut self) -> Option<Self::Item> {
		if self.current >= self.len {
			return None;
		}

		let row = self.at(self.current);
		self.current += 1;
		Some(row)
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		let remaining = self.len.saturating_sub(self.current);
		(remaining, Some(remaining))
	}
}

impl ExactSizeIterator for ResultSetRows<'_> {}

impl<'a> DoubleEndedIterator for ResultSetRows<'a> {
	fn next_back(&mut self) -> Option<Self::Item> {
		if self.current >= self.len {
			return None;
		}

		self.len -= 1;
		Some(self.at(self.len))
	}
}

impl ResultSet {
	pub fn rows(&self) -> ResultSetRows<'_> {
		ResultSetRows::new(self)
	}
}

#[cfg(test)]
pub mod tests;

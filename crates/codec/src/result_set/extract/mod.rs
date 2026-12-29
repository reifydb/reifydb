// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error,
	fmt::{self, Display, Formatter},
	slice::Iter,
};

use reifydb_value::value::{
	Value,
	try_from::{FromValueError, TryFromValue},
};

use crate::{
	result_set::ResultSet,
	row::view::{Row, RowSlot},
};

#[derive(Debug, Clone, PartialEq)]
pub enum ResultSetError {
	ColumnNotFound {
		name: String,
	},

	RowOutOfBounds {
		row: usize,
		len: usize,
	},

	ValueError {
		column: String,
		row: usize,
		error: FromValueError,
	},
}

impl Display for ResultSetError {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			ResultSetError::ColumnNotFound {
				name,
			} => {
				write!(f, "column not found: {}", name)
			}
			ResultSetError::RowOutOfBounds {
				row,
				len,
			} => {
				write!(f, "row {} out of bounds (result set has {} rows)", row, len)
			}
			ResultSetError::ValueError {
				column,
				row,
				error,
			} => {
				write!(f, "error extracting column '{}' row {}: {}", column, row, error)
			}
		}
	}
}

impl error::Error for ResultSetError {}

pub struct ColumnValues<'result_set> {
	rows: Iter<'result_set, Row>,
	slot: RowSlot,
}

impl Iterator for ColumnValues<'_> {
	type Item = Value;

	fn next(&mut self) -> Option<Value> {
		self.rows.next().map(|row| row.value(self.slot))
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.rows.size_hint()
	}
}

impl ResultSet {
	pub fn column(&self, name: &str) -> Option<ColumnValues<'_>> {
		let column = self.layout.columns().iter().find(|column| column.name == name)?;
		let slot = column.slot;
		Some(ColumnValues {
			rows: self.rows.iter(),
			slot,
		})
	}

	pub fn try_column(&self, name: &str) -> Result<ColumnValues<'_>, ResultSetError> {
		self.column(name).ok_or_else(|| ResultSetError::ColumnNotFound {
			name: name.to_string(),
		})
	}

	pub fn row_count(&self) -> usize {
		self.rows.len()
	}

	pub fn get<T: TryFromValue>(&self, column: &str, row: usize) -> Result<Option<T>, ResultSetError> {
		let slot = self
			.layout
			.columns()
			.iter()
			.find(|layout_column| layout_column.name == column)
			.ok_or_else(|| ResultSetError::ColumnNotFound {
				name: column.to_string(),
			})?
			.slot;
		let len = self.rows.len();
		let Some(found) = self.rows.get(row) else {
			return Err(ResultSetError::RowOutOfBounds {
				row,
				len,
			});
		};

		match found.value(slot) {
			Value::None {
				..
			} => Ok(None),
			value => T::try_from_value(&value).map(Some).map_err(|e| ResultSetError::ValueError {
				column: column.to_string(),
				row,
				error: e,
			}),
		}
	}
}

#[cfg(test)]
pub mod tests;

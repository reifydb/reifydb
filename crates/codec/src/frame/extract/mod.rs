// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error,
	fmt::{self, Display, Formatter},
};

use reifydb_value::value::{
	Value,
	try_from::{FromValueError, TryFromValue},
};

use crate::frame::Frame;

#[derive(Debug, Clone, PartialEq)]
pub enum FrameError {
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

impl Display for FrameError {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			FrameError::ColumnNotFound {
				name,
			} => {
				write!(f, "column not found: {}", name)
			}
			FrameError::RowOutOfBounds {
				row,
				len,
			} => {
				write!(f, "row {} out of bounds (frame has {} rows)", row, len)
			}
			FrameError::ValueError {
				column,
				row,
				error,
			} => {
				write!(f, "error extracting column '{}' row {}: {}", column, row, error)
			}
		}
	}
}

impl error::Error for FrameError {}

impl Frame {
	pub fn column(&self, name: &str) -> Option<impl Iterator<Item = Value> + '_> {
		let column = self.layout.columns().iter().find(|column| column.name == name)?;
		let slot = column.slot;
		Some(self.rows.iter().map(move |row| row.value(slot)))
	}

	pub fn try_column(&self, name: &str) -> Result<impl Iterator<Item = Value> + '_, FrameError> {
		self.column(name).ok_or_else(|| FrameError::ColumnNotFound {
			name: name.to_string(),
		})
	}

	pub fn row_count(&self) -> usize {
		self.rows.len()
	}

	pub fn get<T: TryFromValue>(&self, column: &str, row: usize) -> Result<Option<T>, FrameError> {
		let slot = self
			.layout
			.columns()
			.iter()
			.find(|layout_column| layout_column.name == column)
			.ok_or_else(|| FrameError::ColumnNotFound {
				name: column.to_string(),
			})?
			.slot;
		let len = self.rows.len();
		let Some(found) = self.rows.get(row) else {
			return Err(FrameError::RowOutOfBounds {
				row,
				len,
			});
		};

		match found.value(slot) {
			Value::None {
				..
			} => Ok(None),
			value => T::try_from_value(&value).map(Some).map_err(|e| FrameError::ValueError {
				column: column.to_string(),
				row,
				error: e,
			}),
		}
	}
}

#[cfg(test)]
pub mod tests;

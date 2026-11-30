// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error,
	fmt::{self, Display, Formatter},
};

use super::frame::Frame;
use crate::value::{
	column_view::ColumnView,
	try_from::{FromValueError, TryFromValue},
};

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

	InvalidColumn {
		name: String,
		message: String,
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
			FrameError::InvalidColumn {
				name,
				message,
			} => {
				write!(f, "column '{}' does not match its field: {}", name, message)
			}
		}
	}
}

impl error::Error for FrameError {}

impl Frame {
	pub fn column(&self, name: &str) -> Result<Option<ColumnView<'_>>, FrameError> {
		let schema = self.batch.schema_ref();
		let Some(index) = schema.fields().iter().position(|field| field.name() == name) else {
			return Ok(None);
		};
		ColumnView::try_from((self.batch.column(index), schema.field(index))).map(Some).map_err(|error| {
			FrameError::InvalidColumn {
				name: name.to_string(),
				message: error.to_string(),
			}
		})
	}

	pub fn try_column(&self, name: &str) -> Result<ColumnView<'_>, FrameError> {
		self.column(name)?.ok_or_else(|| FrameError::ColumnNotFound {
			name: name.to_string(),
		})
	}

	pub fn row_count(&self) -> usize {
		self.batch.num_rows()
	}

	pub fn get<T: TryFromValue>(&self, column: &str, row: usize) -> Result<Option<T>, FrameError> {
		let col = self.try_column(column)?;
		let len = col.len();

		if row >= len {
			return Err(FrameError::RowOutOfBounds {
				row,
				len,
			});
		}

		if !col.is_defined(row) {
			return Ok(None);
		}

		let value = col.get_value(row);
		T::try_from_value(&value).map(Some).map_err(|e| FrameError::ValueError {
			column: column.to_string(),
			row,
			error: e,
		})
	}
}

#[cfg(test)]
pub mod tests;

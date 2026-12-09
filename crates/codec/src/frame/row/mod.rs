// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, rc::Rc};

use reifydb_value::value::{Value, try_from::TryFromValue};

use crate::{
	frame::{Frame, extract::FrameError},
	row::view::{Row, RowSlot},
};

#[derive(Debug)]
pub struct FrameRow<'a> {
	slots: Rc<HashMap<&'a str, RowSlot>>,
	row: &'a Row,
	row_idx: usize,
}

impl<'a> FrameRow<'a> {
	pub fn get<T: TryFromValue>(&self, column: &str) -> Result<Option<T>, FrameError> {
		let slot = *self.slots.get(column).ok_or_else(|| FrameError::ColumnNotFound {
			name: column.to_string(),
		})?;

		match self.row.value(slot) {
			Value::None {
				..
			} => Ok(None),
			value => T::try_from_value(&value).map(Some).map_err(|e| FrameError::ValueError {
				column: column.to_string(),
				row: self.row_idx,
				error: e,
			}),
		}
	}
}

pub struct FrameRows<'a> {
	slots: Rc<HashMap<&'a str, RowSlot>>,
	rows: &'a [Row],
	current: usize,
	len: usize,
}

impl<'a> FrameRows<'a> {
	fn new(frame: &'a Frame) -> Self {
		let slots = frame.layout.columns().iter().map(|column| (column.name.as_str(), column.slot)).collect();
		Self {
			slots: Rc::new(slots),
			rows: &frame.rows,
			current: 0,
			len: frame.rows.len(),
		}
	}

	fn at(&self, row_idx: usize) -> FrameRow<'a> {
		FrameRow {
			slots: Rc::clone(&self.slots),
			row: &self.rows[row_idx],
			row_idx,
		}
	}
}

impl<'a> Iterator for FrameRows<'a> {
	type Item = FrameRow<'a>;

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

impl ExactSizeIterator for FrameRows<'_> {}

impl<'a> DoubleEndedIterator for FrameRows<'a> {
	fn next_back(&mut self) -> Option<Self::Item> {
		if self.current >= self.len {
			return None;
		}

		self.len -= 1;
		Some(self.at(self.len))
	}
}

impl Frame {
	pub fn rows(&self) -> FrameRows<'_> {
		FrameRows::new(self)
	}
}

#[cfg(test)]
pub mod tests;

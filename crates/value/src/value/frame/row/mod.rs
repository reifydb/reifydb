// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, rc::Rc};

use super::{extract::FrameError, frame::Frame};
use crate::{
	error::ValueError,
	value::{column_view::ColumnView, try_from::TryFromValue},
};

#[derive(Debug)]
struct ColumnIndex<'a> {
	by_name: HashMap<String, usize>,
	views: Vec<Result<ColumnView<'a>, ValueError>>,
}

impl<'a> ColumnIndex<'a> {
	fn new(frame: &'a Frame) -> Self {
		let schema = frame.batch.schema_ref();
		let mut by_name = HashMap::with_capacity(schema.fields().len());
		let mut views = Vec::with_capacity(schema.fields().len());
		for (idx, (field, array)) in schema.fields().iter().zip(frame.batch.columns()).enumerate() {
			by_name.insert(field.name().clone(), idx);
			views.push(ColumnView::try_from((array, field.as_ref())));
		}
		Self {
			by_name,
			views,
		}
	}

	fn get(&self, name: &str) -> Option<&Result<ColumnView<'a>, ValueError>> {
		self.by_name.get(name).map(|&idx| &self.views[idx])
	}
}

#[derive(Debug)]
pub struct FrameRow<'a> {
	index: Rc<ColumnIndex<'a>>,
	row_idx: usize,
}

impl<'a> FrameRow<'a> {
	pub fn get<T: TryFromValue>(&self, column: &str) -> Result<Option<T>, FrameError> {
		let col = match self.index.get(column) {
			Some(Ok(view)) => view,
			Some(Err(error)) => {
				return Err(FrameError::InvalidColumn {
					name: column.to_string(),
					message: error.to_string(),
				});
			}
			None => {
				return Err(FrameError::ColumnNotFound {
					name: column.to_string(),
				});
			}
		};

		if !col.is_defined(self.row_idx) {
			return Ok(None);
		}

		let value = col.get_value(self.row_idx);
		T::try_from_value(&value).map(Some).map_err(|e| FrameError::ValueError {
			column: column.to_string(),
			row: self.row_idx,
			error: e,
		})
	}
}

pub struct FrameRows<'a> {
	index: Rc<ColumnIndex<'a>>,
	current: usize,
	len: usize,
}

impl<'a> FrameRows<'a> {
	pub(super) fn new(frame: &'a Frame) -> Self {
		Self {
			index: Rc::new(ColumnIndex::new(frame)),
			current: 0,
			len: frame.batch.num_rows(),
		}
	}
}

impl<'a> Iterator for FrameRows<'a> {
	type Item = FrameRow<'a>;

	fn next(&mut self) -> Option<Self::Item> {
		if self.current >= self.len {
			return None;
		}

		let row = FrameRow {
			index: Rc::clone(&self.index),
			row_idx: self.current,
		};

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

		Some(FrameRow {
			index: Rc::clone(&self.index),
			row_idx: self.len,
		})
	}
}

impl Frame {
	pub fn rows(&self) -> FrameRows<'_> {
		FrameRows::new(self)
	}
}

#[cfg(test)]
pub mod tests;

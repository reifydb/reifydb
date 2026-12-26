// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_value::value::row_number::RowNumber;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Column<T> {
	Same(T),
	Each(Vec<T>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Rows {
	Range {
		first: RowNumber,
		len: u32,
	},
	List(Vec<RowNumber>),
}

impl<T: Clone + PartialEq> Column<T> {
	pub(crate) fn of(values: Vec<T>) -> Self {
		let mut column = Column::Each(values);
		column.tighten();
		column
	}

	pub(crate) fn get(&self, index: usize) -> &T {
		match self {
			Column::Same(value) => value,
			Column::Each(values) => &values[index],
		}
	}

	fn open(&mut self, len: usize) -> &mut Vec<T> {
		if let Column::Same(value) = self {
			*self = Column::Each(vec![value.clone(); len]);
		}
		match self {
			Column::Each(values) => values,
			Column::Same(_) => unreachable!("the column was just opened"),
		}
	}

	fn tighten(&mut self) {
		if let Column::Each(values) = self
			&& values.iter().all(|value| *value == values[0])
		{
			*self = Column::Same(values.swap_remove(0));
		}
	}

	pub(crate) fn insert(&mut self, index: usize, len: usize, value: T) {
		if matches!(self, Column::Same(same) if *same == value) {
			return;
		}
		self.open(len).insert(index, value);
	}

	pub(crate) fn set(&mut self, index: usize, len: usize, value: T) -> T {
		let old = self.get(index).clone();
		if old != value {
			self.open(len)[index] = value;
			self.tighten();
		}
		old
	}

	pub(crate) fn split_off(&mut self, at: usize) -> Self {
		match self {
			Column::Same(value) => Column::Same(value.clone()),
			Column::Each(values) => {
				let right = Column::of(values.split_off(at));
				self.tighten();
				right
			}
		}
	}
}

impl Rows {
	pub(crate) fn of(rows: Vec<RowNumber>) -> Self {
		let (first, last) = (rows[0], rows[rows.len() - 1]);
		if last.0 - first.0 == rows.len() as u64 - 1 {
			Rows::Range {
				first,
				len: rows.len() as u32,
			}
		} else {
			Rows::List(rows)
		}
	}

	pub(crate) fn len(&self) -> usize {
		match self {
			Rows::Range {
				len,
				..
			} => *len as usize,
			Rows::List(rows) => rows.len(),
		}
	}

	pub(crate) fn get(&self, index: usize) -> RowNumber {
		match self {
			Rows::Range {
				first,
				..
			} => RowNumber(first.0 + index as u64),
			Rows::List(rows) => rows[index],
		}
	}

	pub(crate) fn find(&self, row: RowNumber) -> Result<usize, usize> {
		match self {
			Rows::Range {
				first,
				len,
			} => {
				if row < *first {
					Err(0)
				} else if row.0 - first.0 < u64::from(*len) {
					Ok((row.0 - first.0) as usize)
				} else {
					Err(*len as usize)
				}
			}
			Rows::List(rows) => rows.binary_search(&row),
		}
	}

	pub(crate) fn insert(&mut self, index: usize, row: RowNumber) {
		if let Rows::Range {
			first,
			len,
		} = self
		{
			if index == 0 && first.0 - row.0 == 1 {
				*first = row;
				*len += 1;
				return;
			}
			if index > 0 && row.0 - first.0 == u64::from(*len) {
				*len += 1;
				return;
			}
		}
		let mut rows = self.take();
		rows.insert(index, row);
		*self = Rows::of(rows);
	}

	fn take(&mut self) -> Vec<RowNumber> {
		match self {
			Rows::Range {
				first,
				len,
			} => (0..u64::from(*len)).map(|index| RowNumber(first.0 + index)).collect(),
			Rows::List(rows) => mem::take(rows),
		}
	}

	pub(crate) fn split_off(&mut self, at: usize) -> Self {
		match self {
			Rows::Range {
				first,
				len,
			} => {
				let right = Rows::Range {
					first: RowNumber(first.0 + at as u64),
					len: *len - at as u32,
				};
				*len = at as u32;
				right
			}
			Rows::List(rows) => {
				let right = Rows::of(rows.split_off(at));
				*self = Rows::of(mem::take(rows));
				right
			}
		}
	}
}

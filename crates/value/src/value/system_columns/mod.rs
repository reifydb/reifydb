// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt::{self, Display, Formatter},
	ops::Range,
};

use crate::value::{datetime::DateTime, row_number::RowNumber, value_type::ValueType};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SystemColumn {
	RowNumbers,
	Partitions,
	CreatedAt,
	UpdatedAt,
	Time,
	CommitVersion,
	Sequence,
}

impl SystemColumn {
	pub const ALL: [SystemColumn; 7] = [
		SystemColumn::RowNumbers,
		SystemColumn::Partitions,
		SystemColumn::CreatedAt,
		SystemColumn::UpdatedAt,
		SystemColumn::Time,
		SystemColumn::CommitVersion,
		SystemColumn::Sequence,
	];

	pub const fn name(self) -> &'static str {
		match self {
			SystemColumn::RowNumbers => "#rownum",
			SystemColumn::Partitions => "#partition",
			SystemColumn::CreatedAt => "#created_at",
			SystemColumn::UpdatedAt => "#updated_at",
			SystemColumn::Time => "#time",
			SystemColumn::CommitVersion => "#commit_version",
			SystemColumn::Sequence => "#sequence",
		}
	}

	pub const fn ty(self) -> ValueType {
		match self {
			SystemColumn::RowNumbers => ValueType::Uint64,
			SystemColumn::Partitions => ValueType::Uint128,
			SystemColumn::CreatedAt => ValueType::DateTime,
			SystemColumn::UpdatedAt => ValueType::DateTime,
			SystemColumn::Time => ValueType::DateTime,
			SystemColumn::CommitVersion => ValueType::Uint64,
			SystemColumn::Sequence => ValueType::Uint64,
		}
	}

	pub fn from_name(name: &str) -> Option<SystemColumn> {
		SystemColumn::ALL.into_iter().find(|column| column.name() == name)
	}
}

impl Display for SystemColumn {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.write_str(self.name())
	}
}

pub type RowTimes<'a> = SystemCells<'a, DateTime>;

pub type RowNumbers<'a> = SystemCells<'a, RowNumber>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SystemCells<'a, T> {
	values: &'a [T],
	defined: Option<(&'a [u8], usize)>,
}

pub struct SystemCellValues<'cells, 'a, T> {
	cells: &'cells SystemCells<'a, T>,
	indexes: Range<usize>,
}

impl<'a, T: Copy> SystemCells<'a, T> {
	pub const EMPTY: Self = Self {
		values: &[],
		defined: None,
	};

	pub fn new(values: &'a [T], defined: Option<(&'a [u8], usize)>) -> Self {
		Self {
			values,
			defined,
		}
	}

	pub fn len(&self) -> usize {
		self.values.len()
	}

	pub fn is_empty(&self) -> bool {
		self.values.is_empty()
	}

	pub fn get(&self, index: usize) -> Option<T> {
		let value = *self.values.get(index)?;
		match self.defined {
			Some((bits, offset)) => {
				let bit = offset + index;
				bits.get(bit / 8).is_some_and(|byte| byte & (1 << (bit % 8)) != 0).then_some(value)
			}
			None => Some(value),
		}
	}

	pub fn iter(&self) -> SystemCellValues<'_, 'a, T> {
		let indexes = 0..self.len();
		SystemCellValues {
			cells: self,
			indexes,
		}
	}

	pub fn values(&self) -> &'a [T] {
		self.values
	}

	pub fn defined(&self) -> Option<(&'a [u8], usize)> {
		self.defined
	}
}

impl<T> Iterator for SystemCellValues<'_, '_, T>
where
	T: Copy,
{
	type Item = Option<T>;

	fn next(&mut self) -> Option<Option<T>> {
		let index = self.indexes.next()?;
		Some(self.cells.get(index))
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.indexes.size_hint()
	}
}

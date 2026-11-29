// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::LineColumn;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Line(usize);

#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub(crate) struct Offset(usize);

impl Line {
	pub(crate) fn new(number: usize) -> Line {
		Line(number)
	}

	pub(crate) fn number(self) -> usize {
		self.0
	}

	pub(crate) fn advance(&self, count: usize) -> Line {
		Line(self.0 + count)
	}

	pub(crate) fn is_followed_by(&self, next: Line) -> bool {
		next.0 <= self.0 + 1
	}
}

impl From<LineColumn> for Line {
	fn from(at: LineColumn) -> Line {
		Line(at.line)
	}
}

impl Offset {
	pub(crate) const START: Offset = Offset(0);

	pub(crate) fn new(bytes: usize) -> Offset {
		Offset(bytes)
	}

	pub(crate) fn bytes(&self) -> usize {
		self.0
	}

	pub(crate) fn advance(&self, length: usize) -> Offset {
		Offset(self.0 + length)
	}

	pub(crate) fn is_at_or_before(&self, other: Offset) -> bool {
		self.0 <= other.0
	}
}

#[cfg(test)]
mod tests;

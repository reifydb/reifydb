// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Rows(usize);

impl Rows {
	pub const MIN: Self = Self(4);

	pub const fn new(rows: usize) -> Self {
		Self(rows)
	}

	pub const fn rows(self) -> usize {
		self.0
	}
}

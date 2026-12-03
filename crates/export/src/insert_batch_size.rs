// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct InsertBatchSize(usize);

impl InsertBatchSize {
	pub const DEFAULT: Self = Self(500);

	pub const fn new(rows: usize) -> Self {
		Self(rows)
	}

	pub const fn rows(self) -> usize {
		self.0
	}
}

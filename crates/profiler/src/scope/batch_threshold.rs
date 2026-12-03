// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BatchThreshold(usize);

impl BatchThreshold {
	pub const DEFAULT: Self = Self(256);

	pub const fn new(records: usize) -> Self {
		Self(records)
	}

	pub const fn records(self) -> usize {
		self.0
	}
}

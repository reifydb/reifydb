// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RangesBeforeEscalation(usize);

impl RangesBeforeEscalation {
	pub const MAX: Self = Self(1024);

	pub const fn new(ranges: usize) -> Self {
		Self(ranges)
	}

	pub const fn ranges(self) -> usize {
		self.0
	}
}

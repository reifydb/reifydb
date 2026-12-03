// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CoverageIntervals(usize);

impl CoverageIntervals {
	pub const DEFAULT: Self = Self(256);

	pub const fn new(intervals: usize) -> Self {
		Self(intervals)
	}

	pub const fn intervals(self) -> usize {
		self.0
	}
}

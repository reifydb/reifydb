// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct GapGuard(usize);

impl GapGuard {
	pub const DEFAULT: Self = Self(4);

	pub const fn new(gaps: usize) -> Self {
		Self(gaps)
	}

	pub const fn gaps(self) -> usize {
		self.0
	}
}

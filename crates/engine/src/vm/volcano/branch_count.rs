// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BranchCount(usize);

impl BranchCount {
	pub const MAX: Self = Self(64);
	pub const ZERO: Self = Self(0);

	pub const fn next(self) -> Self {
		Self(self.0 + 1)
	}
}

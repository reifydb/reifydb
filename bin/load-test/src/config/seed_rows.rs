// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SeedRows(u64);

impl SeedRows {
	pub const DEFAULT: Self = Self(10_000);

	pub const fn rows(self) -> u64 {
		self.0
	}
}

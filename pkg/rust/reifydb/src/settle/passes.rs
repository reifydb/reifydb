// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Passes(u32);

impl Passes {
	pub const DEFAULT: Self = Self(64);

	pub const fn passes(self) -> u32 {
		self.0
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct OptionDepth(u8);

impl OptionDepth {
	pub const MAX: Self = Self(3);

	pub const fn new(depth: u8) -> Self {
		Self(depth)
	}

	pub const fn depth(self) -> u8 {
		self.0
	}
}

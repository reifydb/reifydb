// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct NestingDepth(u16);

impl NestingDepth {
	pub const MAX: Self = Self(128);

	pub const fn depth(self) -> u16 {
		self.0
	}
}

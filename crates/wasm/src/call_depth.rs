// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CallDepth(u32);

impl CallDepth {
	pub const fn new(depth: u32) -> Self {
		Self(depth)
	}

	pub const fn depth(self) -> u32 {
		self.0
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Instructions(u64);

impl Instructions {
	pub const fn new(instructions: u64) -> Self {
		Self(instructions)
	}

	pub const fn instructions(self) -> u64 {
		self.0
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Attempts(u32);

impl Attempts {
	pub const fn new(attempts: u32) -> Self {
		Self(attempts)
	}

	pub const fn attempts(self) -> u32 {
		self.0
	}
}

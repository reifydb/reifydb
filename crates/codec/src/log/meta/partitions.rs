// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Partitions(u32);

impl Partitions {
	pub const DEFAULT: Self = Self(4);

	pub const fn new(partitions: u32) -> Self {
		Self(partitions)
	}

	pub const fn partitions(self) -> u32 {
		self.0
	}
}

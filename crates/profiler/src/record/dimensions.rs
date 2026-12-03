// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Dimensions(usize);

impl Dimensions {
	pub const MAX: Self = Self(2);

	pub const fn new(count: usize) -> Self {
		Self(count)
	}

	pub const fn count(self) -> usize {
		self.0
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Extras(usize);

impl Extras {
	pub const MAX: Self = Self(4);

	pub const fn new(count: usize) -> Self {
		Self(count)
	}

	pub const fn count(self) -> usize {
		self.0
	}
}

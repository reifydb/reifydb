// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Iterations(usize);

impl Iterations {
	pub const MAX: Self = Self(10_000);

	pub const fn iterations(self) -> usize {
		self.0
	}
}
